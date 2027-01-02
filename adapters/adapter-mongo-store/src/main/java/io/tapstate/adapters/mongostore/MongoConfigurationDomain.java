package io.tapstate.adapters.mongostore;

import com.mongodb.MongoOperationTimeoutException;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.client.ClientSession;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Function;
import com.mongodb.ReadPreference;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.AuditStore;
import io.tapstate.spi.store.TokenStore;
import io.tapstate.spi.store.ClusterIdentityStore;
import io.tapstate.spi.store.FirstAdminStore;
import io.tapstate.spi.store.UserStore;
import io.tapstate.spi.store.CatalogStore;
import io.tapstate.spi.store.PipelineLayoutStore;
import io.tapstate.spi.store.PipelineDraftStore;
import io.tapstate.spi.store.PipelineStateMappings;
import io.tapstate.spi.store.RequiredNoteStore;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageBindingStore;
import io.tapstate.spi.store.StorageSetupStateStore;
import io.tapstate.spi.store.IoError;
import org.bson.Document;

import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.CacheAuthScope;
import io.tapstate.spi.store.CachePreparation;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.PipelinePreparation;
import io.tapstate.spi.store.PipelineStateMapping;
import io.tapstate.spi.store.StorageRecoveryCommands;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Base64;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Opens an already initialized configuration domain without opening any cache or business resource.
 * Bootstrap owns creation of identity, schema and key facts. Ordinary opens only verify them and never
 * run the old shared-database migrations or infer a new installation from missing records.
 */
public final class MongoConfigurationDomain implements AutoCloseable {
    private static final String CLUSTER_ROW_ID = "cluster";
    private static final String MAPPING_SLOT = "mapping";
    private static final String PIPELINE_SLOT = "pipeline";
    private static final String PROJECT_STAGE = "$project";
    private static final String MATCH_STAGE = "$match";
    private static final String LIMIT_STAGE = "$limit";
    private static final String LITERAL_STAGE = "$literal";
    private static final String EXPRESSION_STAGE = "$expr";
    private static final String LAYOUT_ID_FIELD = "layoutId";
    private static final String INTENT_SLOT = "intent";
    private static final String IDENTITY_SLOT = "identity";
    private static final String SETUP_SLOT = "setup";
    private static final String BINDING_SLOT = "binding";
    private static final String RECOVERY_SLOT = "recovery";
    private static final String SOURCE_SLOT = "source";
    private static final String GLOBAL_SLOT = "global";
    private static final String VALUE_FIELD = "value";
    private static final String BINDING_VERSION_FIELD = "bindingVersion";
    private static final String SOURCE_COLLISION_SLOT = "sourceCollision";
    private static final List<SystemCollections> DISPLAY_FOREIGN_KINDS = List.of(
            SystemCollections.TRANSFORM_DEFINITIONS, SystemCollections.VIEW_DEFINITIONS, SystemCollections.SERVE_DEFINITIONS);
    static final String LAYOUT = "three-layer-v1";
    static final int SCHEMA_VERSION = MongoAiConversationSchema.VERSION;
    private final MongoConnection connection;
    private final MongoConfigurationArtifactStore artifacts;
    private final MongoConfigurationCatalogStore catalog;
    private final PipelineLayoutStore layouts;
    private final PipelineStateMappings pipelineStates;
    private final MongoRequiredNoteStore requiredNotes;
    private final MongoStorageBindingStore bindings;
    private final MongoConfigurationSecurityStores security;
    private final MongoFirstAdminStore firstAdmin;
    private final MongoConfigurationDraftStore drafts;
    private final PersistentKey configurationKey;
    private final String clusterId;
    private final int installedSchemaVersion;
    private final boolean admissionEnabled;
    private final boolean firstClearingStopEnabled;
    private final boolean durableStopCompletion;
    private final boolean openedWithAiOnlySchema;
    private MongoValidationPreparations validationPreparations;
    private volatile boolean requireValidationHandoff;
    private final java.util.concurrent.atomic.AtomicBoolean closed = new java.util.concurrent.atomic.AtomicBoolean();
    private record VerifiedAlertSchema(Document marker, long verifiedAt) {}
    // Verification replaces the whole snapshot. Readers only compare the published BSON marker.
    @SuppressWarnings("java:S3077")
    private volatile VerifiedAlertSchema verifiedAlertSchema;
    private ScheduledExecutorService alertSchemaVerifier;

    MongoConfigurationDomain(MongoConnection connection, String clusterId) {
        this.connection = connection;
        this.clusterId = clusterId;
        MongoDatabase database = connection.database();
        OpeningFacts facts = openingFacts(connection.client(), database);
        Document schema = facts.schema();
        int installed = verifiedSchemaVersion(facts.identity(), schema, clusterId);
        if (installed > SCHEMA_VERSION) {
            throw new TapstateException(MigrationError.DATA_NEWER_THAN_BINARY,
                    Map.of("installed", String.valueOf(installed), "supported", String.valueOf(SCHEMA_VERSION)), null);
        }
        this.installedSchemaVersion = installed;
        this.admissionEnabled = MongoStartAdmissionSchema.enabled(schema);
        this.firstClearingStopEnabled = MongoFirstClearingStopSchema.enabled(schema, clusterId);
        this.durableStopCompletion = MongoStartAdmissionSchema.baseVersion(schema) == MongoStopReservation.CONFIG_VERSION;
        this.openedWithAiOnlySchema = MongoValidationSchema.isAiOnlyVersion(schema);
        if (openedWithAiOnlySchema) MongoValidationSchema.requireAiOnlyIdentity(schema);
        if (MongoValidationSchema.configurationDeclaresValidation(schema))
            StoreIo.run(() -> MongoValidationSchema.requireReady(database, true));
        Document version = facts.version();
        if (version == null || !(version.get("revision") instanceof Long revision)
                || revision < 0 || revision == Long.MAX_VALUE) {
            throw unreadable(ConfigurationVersion.ID, "revision");
        }
        PersistentKey key = new PersistentKey(database, clusterId, facts.key());
        MongoAlertStorageSchema.verifyAuthorityState(schema, version, clusterId, key.current().activeKeyId());
        this.configurationKey = key;
        this.artifacts = new MongoConfigurationArtifactStore(connection.client(), database, key);
        this.requiredNotes = new MongoRequiredNoteStore(connection.client(), database, key);
        this.catalog = new MongoConfigurationCatalogStore(connection.client(), database, key);
        artifacts.verifySourceEnvelopes();
        catalog.verifyEnvelopes();
        this.pipelineStates = new MongoPipelineStateMappings(connection.client(), database);
        this.bindings = new MongoStorageBindingStore(connection.client(), database, key);
        bindings.load();
        this.security = new MongoConfigurationSecurityStores(connection.client(), database, clusterId);
        security.verify();
        this.firstAdmin = new MongoFirstAdminStore(connection.client(), database, bindings);
        firstAdmin.load();
        this.layouts = new MongoPipelineLayoutStore(connection.client(),
                SystemCollections.CONFIG_PIPELINE_LAYOUTS.on(database),
                SystemCollections.CONFIGURATION_VERSION.on(database));
        this.drafts = new MongoConfigurationDraftStore(connection.client(), database, key, artifacts, connection.modelWatchTiming());
        drafts.verify();
        if (MongoAiConversationSchema.ready(schema, clusterId, key.current().activeKeyId())) {
            MongoAiConversationSchema.verify(database);
            drafts.attach(new MongoAiConversationStore(connection.client(), database, key, clusterId, firstAdmin, drafts));
        }
    }

    private static int verifiedSchemaVersion(Document identity, Document schema, String clusterId) {
        if (identity == null || !clusterId.equals(identity.get("clusterId"))
                || !LAYOUT.equals(identity.get(LAYOUT_ID_FIELD))
                || !(identity.get(BINDING_VERSION_FIELD) instanceof Long binding) || binding < 0) {
            throw unreadable(CLUSTER_ROW_ID, IDENTITY_SLOT);
        }
        if (schema == null || !(schema.get("installedVersion") instanceof Integer installed) || installed < 1) {
            throw unreadable("config", "installedVersion");
        }
        return installed;
    }

    public record SchemaVersions(int installed, int supported) { }

    /** Offline inspection reads only the original cluster identity and CONFIG marker in one snapshot. */
    public static SchemaVersions inspectSchema(MongoConnectionSettings settings, String clusterId) {
        Objects.requireNonNull(clusterId, "expectedClusterId");
        if (clusterId.isBlank()) throw new IllegalArgumentException("expected Cluster identity must not be blank");
        try (var connection = MongoConnection.forConfiguration(settings)) {
            var timeout = settings.serverSelectionTimeout();
            if (!timeout.isPositive()) {
                throw StoreIo.coded(new MongoOperationTimeoutException("read budget exhausted"));
            }
            var budget = new MongoReadBudget(timeout);
            connection.verifyConnectivity(budget);
            var database = connection.database();
            return budget.transaction(connection.client(), session -> {
                var identity = SystemCollections.CONFIG_CLUSTER_IDENTITY.on(database)
                        .find(session, new Document("_id", CLUSTER_ROW_ID)).first();
                var schema = SystemCollections.SCHEMA_MIGRATIONS.on(database)
                        .find(session, new Document("_id", "config")).first();
                int installed = verifiedSchemaVersion(identity, schema, clusterId);
                // Only interpret feature markers for schema versions this build understands.
                if (installed <= SCHEMA_VERSION) MongoFirstClearingStopSchema.enabled(schema, clusterId);
                return new SchemaVersions(installed, SCHEMA_VERSION);
            });
        }
    }

    record OpeningFacts(Document identity, Document schema, Document version, Document key) { }

    static OpeningFacts openingFacts(com.mongodb.client.MongoClient client, MongoDatabase database) {
        return openingFacts(client, database, new MongoReadBudget(java.time.Duration.ofSeconds(5)));
    }

    private static OpeningFacts openingFacts(com.mongodb.client.MongoClient client, MongoDatabase database, MongoReadBudget budget) {
        return budget.transaction(client, session -> new OpeningFacts(
                SystemCollections.CONFIG_CLUSTER_IDENTITY.on(database).find(session, new Document("_id", CLUSTER_ROW_ID)).first(),
                SystemCollections.SCHEMA_MIGRATIONS.on(database).find(session, new Document("_id", "config")).first(),
                SystemCollections.CONFIGURATION_VERSION.on(database).find(session, new Document("_id", ConfigurationVersion.ID)).first(),
                SystemCollections.CLUSTER_KEYS.on(database).find(session, new Document("_id", CLUSTER_ROW_ID)).first()));
    }

    /**
     * Explicit maintenance with other CONFIG writers stopped. An absent marker is never inferred during open.
     * The catalog is observed outside the transaction; publication rechecks the original CONFIG preimage.
     */
    public static boolean prepareConfigComponentIdentity(MongoConnectionSettings settings, String expectedClusterId) {
        try (var connection = MongoConnection.forConfiguration(settings)) {
            connection.verifyConnectivity();
            return prepareConfigComponentIdentity(connection, expectedClusterId, new MongoReadBudget(settings.serverSelectionTimeout()));
        }
    }

    /**
     * Offline activation after the operator has isolated every old writer and taken a coordinated backup.
     * The CACHE lease check is additional evidence and cannot establish process isolation.
     */
    public static boolean enableFirstClearingStop(MongoConnectionSettings settings, String expectedClusterId) {
        return activateOffline(settings, expectedClusterId, (schema, cluster) -> {
            if (MongoFirstClearingStopSchema.enabled(schema, cluster)) return null;
            return MongoStartAdmissionSchema.updateBase(schema, MongoFirstClearingStopSchema.enablement(
                    cluster, MongoFirstClearingStopSchema.componentVersion(schema),
                    Math.max(MongoFirstClearingStopSchema.VERSION, MongoStartAdmissionSchema.baseVersion(schema))));
        });
    }

    /** Raise the CONFIG gate only after fencing old processes and taking a paired pre-upgrade backup. */
    public static boolean enableStopCompletion(MongoConnectionSettings settings, String expectedClusterId) {
        return activateOffline(settings, expectedClusterId, (schema, cluster) ->
                MongoStartAdmissionSchema.baseVersion(schema) == MongoStopReservation.CONFIG_VERSION
                        ? null : MongoFirstClearingStopSchema.stopCompletionUpgrade(schema));
    }

    /** Activates new admission records on an isolated installation. */
    public static boolean enableStartAdmission(MongoConnectionSettings settings, String expectedClusterId) {
        return activateOffline(settings, expectedClusterId, (schema, cluster) -> MongoStartAdmissionSchema.enablement(schema));
    }

    /** Isolated maintenance only. A retry resumes the original persisted operation. */
    public static boolean enableBuilderConversations(MongoConnectionSettings settings, String expectedClusterId) {
        try (var config = expectedClusterId == null ? openExisting(settings) : open(settings, expectedClusterId)) {
            var connection = config.connection;
            var cluster = config.clusterId;
            var schema = openingFacts(connection.client(), connection.database()).schema();
            var key = config.configurationKey.current().activeKeyId();
            if (MongoAiConversationSchema.ready(schema, cluster, key)) return false;
            String operation = schema.containsKey(MongoAiConversationSchema.FIELD)
                    ? schema.get(MongoAiConversationSchema.FIELD, Document.class).getString("operationId")
                    : UUID.randomUUID().toString();
            activateOffline(settings, cluster, (current, id) -> {
                if (!current.equals(schema)) throw startIntentFenced();
                // A retained operation must satisfy the same offline prerequisites as its first attempt.
                return current.containsKey(MongoAiConversationSchema.FIELD)
                        ? new Document(MongoAiConversationSchema.FIELD, current.get(MongoAiConversationSchema.FIELD))
                        : MongoAiConversationSchema.begin(current, id, key, operation);
            });
            MongoAiConversationSchema.prepare(connection, cluster, operation);
            return true;
        }
    }

    private static boolean activateOffline(MongoConnectionSettings settings, String expectedClusterId,
            java.util.function.BiFunction<Document, String, Document> activation) {
        try (var configuration = expectedClusterId == null ? openExisting(settings) : open(settings, expectedClusterId)) {
            var connection = configuration.connection;
            var database = connection.database();
            var original = openingFacts(connection.client(), database);
            var cluster = configuration.clusterId;
            var update = activation.apply(original.schema(), cluster);
            if (update == null) return false;
            var preparation = configuration.bindings.cachePreparation()
                    .orElseThrow(() -> startIntentFenced());
            var binding = configuration.bindings.load().orElseThrow(() -> startIntentFenced());
            try (var cache = MongoCacheDomain.connect(binding.cache(), settings.serverSelectionTimeout(), "config-schema-maintenance")) {
                cache.requireRecoveryTarget(binding);
                cache.verifyStoppedBusiness(preparation);
            }
            var budget = new MongoReadBudget(settings.serverSelectionTimeout());
            return budget.transaction(connection.client(), session -> {
                var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(database);
                var identity = SystemCollections.CONFIG_CLUSTER_IDENTITY.on(database).find(session, new Document("_id", "cluster")).first();
                if (!original.identity().equals(identity) || !configuration.bindings.cachePreparationForTransaction(session)
                        .filter(preparation::equals).isPresent()) throw startIntentFenced();
                if (schemas.updateOne(session, original.schema(), new Document("$set", update)).getMatchedCount() != 1)
                    throw startIntentFenced();
                return true;
            });
        }
    }

    static boolean prepareConfigComponentIdentity(MongoConnection connection, String expectedClusterId, MongoReadBudget budget) {
        var original = openingFacts(connection.client(), connection.database(), budget);
        var schema = original.schema();
        var identity = original.identity();
        if (identity == null || !(identity.get("clusterId") instanceof String cluster) || cluster.isBlank()
                || !LAYOUT.equals(identity.get(LAYOUT_ID_FIELD)) || !(identity.get(BINDING_VERSION_FIELD) instanceof Long binding) || binding < 0
                || expectedClusterId != null && !expectedClusterId.equals(cluster)
                || schema == null || !(schema.get("installedVersion") instanceof Integer version) || version < 1 || version > SCHEMA_VERSION)
            throw MongoValidationSchema.componentIdentityUnverified();
        if (!MongoValidationSchema.isAiOnlyVersion(schema)) {
            MongoValidationSchema.configurationDeclaresValidation(schema);
            return false;
        }
        if (schema.containsKey(MongoValidationSchema.AI_ONLY)) {
            MongoValidationSchema.requireAiOnlyIdentity(schema);
            return false;
        }
        StoreIo.run(() -> MongoValidationSchema.verifyLegacyAiOnlyCatalog(connection.database(), budget));
        return budget.transaction(connection.client(), session -> {
            var database = connection.database();
            var currentIdentity = SystemCollections.CONFIG_CLUSTER_IDENTITY.on(database)
                    .find(session, new Document("_id", CLUSTER_ROW_ID)).first();
            if (!identity.equals(currentIdentity)) throw MongoValidationSchema.componentIdentityUnverified();
            var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(database);
            var current = schemas.find(session, new Document("_id", "config")).first();
            if (new Document(schema).append(MongoValidationSchema.AI_ONLY, true).equals(current)) return false;
            if (!schema.equals(current) || schemas.updateOne(session, schema,
                    new Document("$set", new Document(MongoValidationSchema.AI_ONLY, true))).getMatchedCount() != 1)
                throw MongoValidationSchema.componentIdentityUnverified();
            return true;
        });
    }

    /** The caller supplies the trusted Cluster identity from its deployment or installation context. */
    public static MongoConfigurationDomain open(MongoConnectionSettings settings, String expectedClusterId) {
        Objects.requireNonNull(expectedClusterId, "expectedClusterId");
        if (expectedClusterId.isBlank()) throw new IllegalArgumentException("expected Cluster identity must not be blank");
        MongoConnection connection = MongoConnection.forConfiguration(settings);
        try {
            connection.verifyConnectivity();
            return new MongoConfigurationDomain(connection, expectedClusterId);
        } catch (RuntimeException | Error failure) {
            connection.close();
            throw failure;
        }
    }

    /** An OP restart reads its existing identity from the owner-selected configuration endpoint; it never creates one. */
    public static MongoConfigurationDomain openExisting(MongoConnectionSettings settings) {
        MongoConnection connection = MongoConnection.forConfiguration(settings);
        try {
            connection.verifyConnectivity();
            Document identity = StoreIo.call(() -> durable(SystemCollections.CONFIG_CLUSTER_IDENTITY.on(connection.database()))
                    .find(new Document("_id", CLUSTER_ROW_ID)).first());
            if (identity == null || !(identity.get("clusterId") instanceof String clusterId) || clusterId.isBlank())
                throw unreadable(CLUSTER_ROW_ID, IDENTITY_SLOT);
            return new MongoConfigurationDomain(connection, clusterId);
        } catch (RuntimeException | Error failure) {
            connection.close(); throw failure;
        }
    }

    /** Resumes only retained initial preparations before ordinary CONFIG opening. */
    public static MongoConfigurationDomain openForBusinessStartup(MongoConnectionSettings settings, String expectedClusterId) {
        var connection = MongoConnection.forConfiguration(settings);
        try {
            connection.verifyConnectivity();
            var facts = openingFacts(connection.client(), connection.database());
            if (facts.identity() == null || !(facts.identity().get("clusterId") instanceof String cluster)
                    || cluster.isBlank() || expectedClusterId != null && !expectedClusterId.equals(cluster)
                    || !LAYOUT.equals(facts.identity().get(LAYOUT_ID_FIELD))) throw unreadable(CLUSTER_ROW_ID, IDENTITY_SLOT);
            resumeInitialBuilderConversations(connection, facts, cluster);
            if (MongoValidationSchema.configurationDeclaresValidation(facts.schema())) {
                var marker = MongoValidationSchema.configurationMarker(facts.schema());
                if ("PREPARING".equals(marker.get("phase"))) {
                    java.util.UUID operation;
                    try { operation = java.util.UUID.fromString(marker.getString("operationId")); }
                    catch (IllegalArgumentException invalid) { throw MongoValidationSchema.unreadable("operationId"); }
                    try (var preparation = resumeValidationSchema(settings, cluster, operation)) {
                        var binding = preparation.bindings.load().orElseThrow(MongoValidationSchema::refused);
                        try (var cache = MongoCacheDomain.connect(binding.cache(), settings.serverSelectionTimeout(), "validation-schema-continuation")) {
                            preparation.prepareCache(cache);
                            while (!preparation.advance(20).ready()) { /* Continue the retained bounded operation. */ }
                        }
                    }
                }
            }
            return new MongoConfigurationDomain(connection, cluster);
        } catch (RuntimeException | Error failure) {
            connection.close(); throw failure;
        }
    }

    private static void resumeInitialBuilderConversations(MongoConnection connection, OpeningFacts facts, String cluster) {
        var schema = facts.schema();
        if (schema == null || !schema.containsKey(MongoAiConversationSchema.FIELD)) return;
        if (facts.key() == null || !(facts.key().get("keyId") instanceof String key))
            throw MongoAiConversationSchema.refused();
        if (MongoAiConversationSchema.ready(schema, cluster, key)) return;
        // Only the original unbound installation may continue here. Offline opt-in has its own operation.
        if (!Long.valueOf(0).equals(facts.identity().get(BINDING_VERSION_FIELD))) return;
        var marker = schema.get(MongoAiConversationSchema.FIELD, Document.class);
        var setup = StoreIo.call(() -> SystemCollections.STORAGE_SETUP.on(connection.database())
                .find(new Document("_id", CLUSTER_ROW_ID)).first());
        if (setup == null || !cluster.equals(setup.get("clusterId"))
                || !MongoConfigurationBootstrap.PREPARED.equals(setup.get("phase"))
                || !(setup.get("installationId") instanceof String installation) || installation.isBlank()
                || !(setup.get("generation") instanceof Long generation) || generation < 1
                || !marker.get("operationId").equals(setup.get("operationId"))) return;
        MongoAiConversationSchema.prepare(connection, cluster, marker.getString("operationId"));
    }

    public String clusterId() { requireOpen(); return clusterId; }
    /** The CONFIG schema fact verified when this domain was opened, not a CACHE readiness signal. */
    public int schemaVersion() { requireOpen(); return installedSchemaVersion; }
    public boolean startAdmissionEnabled() { requireOpen(); return admissionEnabled; }
    public boolean durableStopCompletionEnabled() { requireOpen(); return durableStopCompletion; }

    public io.tapstate.spi.store.SrsReplicaSettingsStore srsReplicaSettings() {
        requireOpen();
        return new MongoSrsReplicaSettingsStore(connection.client(), connection.database(), this::requireOpen, artifacts);
    }

    public void prepareSrsReplicaSettings() {
        requireOpen();
        new MongoSrsReplicaSettingsStore(connection.client(), connection.database(), this::requireOpen, artifacts).prepare();
    }

    /** Catalog-only inspection. On-demand collections are inspected when present, not treated as missing. */
    public java.util.List<MongoStructureInspection.Difference> inspectStructure(MongoReadBudget budget) {
        requireOpen();
        var database = connection.database();
        var required = java.util.EnumSet.of(SystemCollections.CONFIG_CLUSTER_IDENTITY, SystemCollections.STORAGE_SETUP,
                SystemCollections.STORAGE_BINDING, SystemCollections.CLUSTER_KEYS, SystemCollections.SCHEMA_MIGRATIONS,
                SystemCollections.CONFIGURATION_VERSION, SystemCollections.CAPTURE_PREPARATIONS, SystemCollections.SOURCES,
                SystemCollections.PDK_NOTE_SCOPES, SystemCollections.PDK_NOTE_CARRIES, SystemCollections.PDK_NOTE_ORIGINS,
                SystemCollections.CONFIGURATION_IMPORTS,
                SystemCollections.CONFIG_PIPELINE_DRAFTS, SystemCollections.CONFIG_NEST_DEAD_LETTERS);
        var schema = StoreIo.call(() -> SystemCollections.SCHEMA_MIGRATIONS.on(budget.database(database))
                .find(new Document("_id", "config")).first());
        var skipped = java.util.EnumSet.noneOf(SystemCollections.class);
        if (schema != null) selectActivatedCollections(schema, required, skipped);
        var selected = java.util.Arrays.stream(SystemCollections.values())
                .filter(table -> table.database() == SystemCollections.Database.CONFIG && !skipped.contains(table))
                .toList();
        observationCollectionsInspected = false;
        var result = MongoStructureInspection.inspect(database,
                MongoStructureInspection.namespaces(selected, required, MongoRateHistoryStore.DEFAULT_RETENTION), budget);
        requireOpen();
        observationCollectionsInspected = result.stream().noneMatch(difference -> MongoPipelineObservationConfig.COLLECTIONS.stream()
                .anyMatch(table -> table.collectionName().equals(difference.collection())));
        return result;
    }

    private void selectActivatedCollections(Document schema, java.util.Set<SystemCollections> required,
            java.util.Set<SystemCollections> skipped) {
        if (Integer.valueOf(1).equals(schema.get(MongoSrsReplicaSettingsStore.SCHEMA_FIELD))) {
            required.add(SystemCollections.SRS_REPLICA_SETTINGS);
        }
        var installed = MongoFirstClearingStopSchema.componentVersion(schema);
        if (Integer.valueOf(2).equals(installed) && !schema.containsKey("validation")
                || Integer.valueOf(MongoValidationSchema.COMPOSED_CONFIGURATION_VERSION).equals(installed))
            required.add(SystemCollections.CONFIG_AI_PROVIDER_SETTINGS);
        selectValidationCollections(schema, required, skipped);
        if (schema.get(MongoAlertStorageSchema.FIELD) instanceof Document marker
                && Integer.valueOf(MongoAlertStorageSchema.VERSION).equals(marker.get("installedVersion")))
            required.addAll(MongoAlertStorageSchema.COLLECTIONS);
        else skipped.addAll(MongoAlertStorageSchema.COLLECTIONS);
        if (MongoAiConversationSchema.ready(schema, clusterId, configurationKey.current().activeKeyId()))
            required.addAll(MongoAiConversationSchema.TABLES);
        else skipped.addAll(MongoAiConversationSchema.TABLES);
    }

    private static void selectValidationCollections(Document schema, java.util.Set<SystemCollections> required,
            java.util.Set<SystemCollections> skipped) {
        if (schema.get("validation") instanceof Document marker && "READY".equals(marker.getString("phase"))) {
            required.addAll(MongoValidationSchema.CONFIG);
            if (MongoValidationSuccessHandoffPreparation.ready(marker))
                required.add(SystemCollections.VALIDATION_SUCCESS_HANDOFFS);
        } else skipped.addAll(MongoValidationSchema.CONFIG);
    }

    /** Feature schema validation is load-only and does not change the global CONFIG version. */
    public int alertSchemaVersion() {
        return alertSchemaVersion(new MongoReadBudget(java.time.Duration.ofSeconds(5)));
    }
    int alertSchemaVersion(MongoReadBudget budget) {
        return alertSchemaReader().load(budget);
    }

    private MongoAlertStorageSchema alertSchemaReader() {
        requireOpen();
        return new MongoAlertStorageSchema(connection.client(), connection.database(), clusterId,
                configurationKey.current().activeKeyId(), this::requireOpen, configurationKey::requireCurrent);
    }

    private synchronized void startAlertSchemaVerification() {
        requireOpen();
        if (alertSchemaVerifier == null) {
            verifyAlertSchema();
            alertSchemaVerifier = Executors.newSingleThreadScheduledExecutor(task -> {
                Thread thread = new Thread(task, "alert-schema-verifier");
                thread.setDaemon(true);
                return thread;
            });
            alertSchemaVerifier.scheduleWithFixedDelay(this::recheckAlertSchema, 5, 5, TimeUnit.SECONDS);
        }
        currentAlertSchema();
    }

    int alertAuthorityVersion(MongoReadBudget budget) {
        var marker = loadAlertAuthority(budget);
        return marker == null ? 0 : marker.getInteger("installedVersion");
    }

    private Document loadAlertAuthority(MongoReadBudget budget) {
        requireOpen();
        return new MongoAlertStorageSchema(connection.client(), connection.database(), clusterId,
                configurationKey.refresh(budget).activeKeyId(), this::requireOpen).loadAuthorityMarker(budget);
    }

    private void verifyAlertSchema() {
        var budget = new MongoReadBudget(java.time.Duration.ofSeconds(5));
        Document marker = loadAlertAuthority(budget);
        if (marker == null || marker.getInteger("installedVersion") != MongoAlertStorageSchema.VERSION)
            throw unreadable("alert-store", "schema-capability");
        verifiedAlertSchema = new VerifiedAlertSchema(marker, System.nanoTime());
    }

    private void recheckAlertSchema() {
        try {
            verifyAlertSchema();
        } catch (RuntimeException unavailable) {
            verifiedAlertSchema = null;
        }
    }

    Document currentAlertSchema() {
        requireOpen();
        var verified = verifiedAlertSchema;
        // Allow the scheduled check its own read budget, but fail closed if it stops progressing.
        if (verified == null || System.nanoTime() - verified.verifiedAt() >= TimeUnit.SECONDS.toNanos(15))
            throw unreadable("alert-store", "schema-capability");
        return verified.marker();
    }

    void requireVerifiedAlertSchema(Document marker) {
        if (!currentAlertSchema().equals(marker)) throw unreadable("alert-store", "schema-capability");
    }

    /** Explicit additive preparation; ordinary opens and reads never repair lost alert resources. */
    public int prepareAlertStorage(String operationId) {
        var budget = new MongoReadBudget(java.time.Duration.ofSeconds(30));
        requireOpen();
        return new MongoAlertStorageSchema(connection.client(), connection.database(), clusterId,
                configurationKey.refresh(budget).activeKeyId(), this::requireOpen).prepare(operationId, budget);
    }

    /** Cloud bootstrap may finish alert preparation from its matching retained setup operation. */
    public void resumeInitialAlertStorage(String operationId) {
        var budget = new MongoReadBudget(java.time.Duration.ofSeconds(30));
        requireOpen();
        new MongoAlertStorageSchema(connection.client(), connection.database(), clusterId,
                configurationKey.refresh(budget).activeKeyId(), this::requireOpen)
                .resumeInitialPreparation(operationId, budget);
    }

    <T> T alertMaintenanceTransaction(MongoReadBudget budget,java.util.function.Function<com.mongodb.client.ClientSession,T> action) {
        requireOpen();return budget.maintenanceTransaction(connection.client(),session->{requireOpen();T result=action.apply(session);requireOpen();return result;});
    }

    /** Load-only maintenance status; an unfinished operation is never presented as query capability 3. */
    public java.util.Optional<io.tapstate.spi.store.AlertQueryPreparation> alertQueryPreparation() {
        var budget = new MongoReadBudget(java.time.Duration.ofSeconds(5)); requireOpen();
        return new MongoAlertStorageSchema(connection.client(), connection.database(), clusterId,
                configurationKey.refresh(budget).activeKeyId(), this::requireOpen).progress(budget);
    }

    /** Adapter-private composition only; production management requires the complete authorization coordinator. */
    MongoAlertConfigurationStore alertDefinitions(io.tapstate.core.alerting.AlarmKey.Scope scope,
            io.tapstate.core.alerting.AlarmTypeCatalog catalog) {
        if (!clusterId.equals(scope.clusterId())) { throw unreadable("alert-configuration", "scope"); }
        if (alertAuthorityVersion(new MongoReadBudget(java.time.Duration.ofSeconds(5))) != MongoAlertStorageSchema.VERSION) {
            throw unreadable("alert-configuration", "schema-not-prepared");
        }
        return new MongoAlertConfigurationStore(connection.database(), scope, catalog, this::requireOpen, configurationKey);
    }

    /** The assembly supplies original trusted host facts; this does not open CACHE or a sender. */
    public io.tapstate.spi.store.AlertStore alerts(io.tapstate.spi.store.AlertStore.Host host,
            io.tapstate.core.alerting.AlarmTypeCatalog catalog,java.time.Clock clock) {
        return alertCoordinator(host, catalog, clock);
    }

    /** The admitted business runtime adds default rule data after deployment of a compatible version. */
    public io.tapstate.spi.store.AlertStore alertsForBoundRuntime(io.tapstate.spi.store.AlertStore.Host host,
            io.tapstate.core.alerting.AlarmTypeCatalog catalog, java.time.Clock clock) {
        var coordinator = alertCoordinator(host, catalog, clock);
        for (String typeId : java.util.List.of(io.tapstate.core.alerting.CacheRtt.TYPE,
                io.tapstate.core.alerting.BuiltinAlarmTypes.SRS_LOG_GAP)) {
            if (catalog.types().stream().anyMatch(type -> typeId.equals(type.id()))) coordinator.ensureBuiltinRule(typeId);
        }
        return coordinator;
    }

    private MongoAlertCoordinator alertCoordinator(io.tapstate.spi.store.AlertStore.Host host,
            io.tapstate.core.alerting.AlarmTypeCatalog catalog, java.time.Clock clock) {
        requireOpen();
        if(!clusterId.equals(host.scope().clusterId()))throw unreadable("alert-store","scope");
        startAlertSchemaVerification();
        return new MongoAlertCoordinator(this,connection.database(),configurationKey,artifacts,security,bindings,host,catalog,clock);
    }

    /** Original trusted assembly only; ordinary construction never prepares lifecycle storage. */
    public io.tapstate.spi.store.AlertNodeLifecycleStore alertNodeLifecycles(io.tapstate.core.alerting.AlarmKey.Scope scope,
            io.tapstate.spi.store.StorageSetupScope setup,Runnable locallyActive) {
        requireOpen();
        if(!clusterId.equals(scope.clusterId()))throw unreadable("alert-node-lifecycle","capability");
        startAlertSchemaVerification();
        return new MongoAlertNodeLifecycleStore(this,connection.database(),configurationKey,bindings,scope,setup,locallyActive);
    }

    <T> T alertTransaction(MongoReadBudget budget, java.util.function.Function<com.mongodb.client.ClientSession, T> action) {
        requireOpen();
        return budget.transaction(connection.client(), session -> { requireOpen(); T value = action.apply(session); requireOpen(); return value; });
    }

    <T> T alertPollingRead(MongoReadBudget budget, Function<ClientSession, T> snapshot, Function<ClientSession, T> fallback) {
        requireOpen();
        return StoreIo.call(() -> {
            if (MongoReadBudget.supportsSnapshotReads(connection.client())) {
                try (var session = connection.client().startSession(com.mongodb.ClientSessionOptions.builder().snapshot(true).build())) {
                    T result = snapshot.apply(session);
                    budget.requireRemaining();
                    requireOpen();
                    if (result != null) return result;
                }
            }
            return alertTransaction(budget, fallback);
        });
    }

    public record ValidationSuccessHandoffStatus(java.util.UUID operationId, boolean ready) {}

    /** Reads the original CONFIG capability, namespace and quota without preparing anything. */
    public static ValidationSuccessHandoffStatus inspectValidationSuccessHandoff(MongoConnectionSettings settings,
            String clusterId) {
        return MongoValidationSuccessHandoffPreparation.inspect(settings, clusterId);
    }

    /** Offline preparation after the installation owner stops and isolates the original writers. */
    static ValidationSuccessHandoffStatus prepareValidationSuccessHandoff(MongoConnectionSettings settings,
            String clusterId, java.util.UUID operationId) {
        return MongoValidationSuccessHandoffPreparation.prepare(settings, clusterId, operationId, null, null);
    }

    /** Offline maintenance with the original installation and deployment binding. */
    public static ValidationSuccessHandoffStatus prepareValidationAlerts(MongoConnectionSettings settings,
            String clusterId, String installationId, io.tapstate.spi.store.StorageBinding.Mode mode, java.util.UUID operationId) {
        return MongoValidationSuccessHandoffPreparation.prepare(settings, clusterId, operationId,
                Objects.requireNonNull(installationId), Objects.requireNonNull(mode));
    }

    /** The server requires the prepared capability before admitting any new FULL permission. */
    public void requireValidationHandoffOnAdmission() {
        requireOpen();
        requireValidationHandoff = true;
    }

    /** Original setup only, before releasing the first business runtime. */
    public void prepareInitialValidationAlertHandoff(CachePreparation original, Runnable active) {
        requireOpen();
        bindings.requireOriginalInitialPreparation(original);
        var budget = new MongoReadBudget(connection.configurationSettings().serverSelectionTimeout());
        new MongoValidationSuccessHandoffPreparation(connection, clusterId, budget).prepareInitial(
                bindings, original, initialValidationSchemaOperation(original), () -> { requireOpen(); active.run(); });
    }

    public record ValidationSuccessCompletion(String key, io.tapstate.spi.store.ValidationReportAdmission.Start original,
            java.time.Instant completedAt) {}

    /** Reads the current generation and the first FULL permission still unissued after an observation. */
    public Optional<Long> validationFullRecoveryFloor(io.tapstate.spi.store.ValidationReportAdmission.Task task,
            Long scheduleRevision, Runnable active) {
        return new MongoValidationAdmissionStore(connection.client(), connection.database(), clusterId,
                () -> { requireOpen(); active.run(); }).fullRecoveryFloor(task, scheduleRevision);
    }

    /** A replay of the exact original failure reuses its first confirmed FULL admission floor. */
    public Optional<Long> validationFailureRecoveryFloor(io.tapstate.spi.store.ValidationReportAdmission.Start original,
            boolean confirmedWithoutReport, Runnable active) {
        return new MongoValidationAdmissionStore(connection.client(), connection.database(), clusterId,
                () -> { requireOpen(); active.run(); }).stableAlertFailureFloor(original, confirmedWithoutReport);
    }

    /** Original successes after CONFIG has durable possession of the completion time. */
    public List<ValidationSuccessCompletion> validationSuccessCompletions(String after, int limit) {
        requireOpen();
        var store = new MongoValidationSuccessHandoffStore(connection.database(), clusterId);
        return new MongoReadBudget(java.time.Duration.ofSeconds(5)).transaction(connection.client(), session ->
                store.completed(session, after, limit).stream()
                        .map(value -> new ValidationSuccessCompletion(value.key(), value.original(), value.completedAt())).toList());
    }

    /** Advances one bounded page independently of the report/task directory and of pipeline ownership. */
    public Optional<String> reconcileValidationSuccessHandoffs(MongoCacheDomain cache, CacheBusinessScope scope,
            String after, int limit, Runnable active) {
        requireOpen();
        active.run();
        var budget = new MongoReadBudget(java.time.Duration.ofSeconds(5));
        var store = new MongoValidationSuccessHandoffStore(connection.database(), clusterId);
        var pending = budget.transaction(connection.client(), session -> store.pending(session, after, limit));
        if (pending.isEmpty()) return Optional.empty();
        var binding = bindings.load().orElseThrow(MongoValidationSchema::refused);
        cache.requireRecoveryTarget(binding);
        for (var entry : pending) {
            if (!scope.equals(entry.scope())) continue;
            requireOpen();
            active.run();
            var evidence = cache.validationSuccessHandoffEvidence(scope, entry.original(), budget);
            if (evidence.terminal() == null && !evidence.fencedWithoutRun()) continue;
            budget.transaction(connection.client(), session -> {
                requireOpen();
                active.run();
                return store.settle(session, entry.original(), scope, evidence);
            });
        }
        return Optional.of(pending.getLast().key());
    }

    /** Reclaim only after both CONFIG legs have completed and the exact CACHE retirement is independent. */
    public void releaseValidationSuccessHandoff(MongoCacheDomain cache,CacheBusinessScope scope,
            ValidationSuccessCompletion completion,Runnable active){
        requireOpen();active.run();
        var budget=new MongoReadBudget(java.time.Duration.ofSeconds(5));
        var store=new MongoValidationSuccessHandoffStore(connection.database(),clusterId);
        var original=completion.original();var completedAt=completion.completedAt();
        var ready=budget.transaction(connection.client(),session->{
            active.run();
            var row=store.completedRow(session,original,completedAt);var progress=store.progress(row);
            return progress!=null&&progress.complete()&&Long.valueOf(scope.bindingVersion()).equals(row.get("bindingVersion"))
                    &&scope.cacheIncarnation().equals(row.get("cacheIncarnation"));
        });
        if(!ready)return;
        cache.requireRecoveryTarget(bindings.load().orElseThrow(MongoValidationSchema::refused));
        if(!cache.releaseValidationHandoffRequirement(scope,original,completedAt,budget))return;
        budget.transaction(connection.client(),session->{
            active.run();
            var row=store.completedRow(session,original,completedAt);var progress=store.progress(row);
            if(progress!=null&&progress.complete())store.release(session,row,original,progress);
            return null;
        });
    }

    /** Load-only progress. Absence does not authorize a normal access path to create identities. */
    public java.util.Optional<io.tapstate.spi.store.SourceIdentityPreparation> sourceIdentityPreparation() {
        var budget = new MongoReadBudget(java.time.Duration.ofSeconds(5)); requireOpen();
        return new MongoSourceIdentityPreparation(connection.client(), connection.database(), clusterId,
                configurationKey.refresh(budget), this::requireOpen).load(budget);
    }

    /** Controlled same-version maintenance only; the installation owner must first stop old writers. */
    public io.tapstate.spi.store.SourceIdentityPreparation prepareSourceIdentities(String operationId) {
        var budget = new MongoReadBudget(java.time.Duration.ofSeconds(30)); requireOpen();
        return new MongoSourceIdentityPreparation(connection.client(), connection.database(), clusterId,
                configurationKey.refresh(budget), this::requireOpen).step(operationId, budget);
    }
    public boolean operatorValidationWritesEnabled() {
        requireOpen();
        return MongoValidationTaskCodec.canWrite(connection.database());
    }

    AutoCloseable permitOperatorValidation(MongoCacheDomain cache) {
        requireOpen();
        return cache.permitOperatorValidation(connection.database());
    }

    public String databaseName() { requireOpen(); return connection.database().getName(); }

    static MongoStorageBindingStore maintenanceBindings(MongoConnection connection, String cluster) {
        return new MongoStorageBindingStore(connection.client(), connection.database(), new PersistentKey(connection.database(), cluster, openingFacts(connection.client(), connection.database()).key()));
    }

    /** Explicit offline maintenance only. The operator must stop old writers before opening it. */
    public static ValidationSchemaPreparation prepareValidationSchema(MongoConnectionSettings settings, String clusterId, java.util.UUID operation) {
        return ValidationSchemaPreparation.open(settings, clusterId, operation, true);
    }

    /** Resume only the original retained maintenance operation; missing version-2 facts are never recreated. */
    public static ValidationSchemaPreparation resumeValidationSchema(MongoConnectionSettings settings, String clusterId, java.util.UUID operation) {
        return ValidationSchemaPreparation.open(settings, clusterId, operation, false);
    }

    /**
     * Installer-owned continuation before the first business runtime. An existing version-one
     * installation is never upgraded here: the initial transition requires no Pipeline mappings and
     * no live CACHE workers. Replays bind the same initial operation and verify retained resources;
     * they cannot reconstruct a missing version-two collection. Ordinary open never calls this.
     * local is a pure, nonblocking lifecycle guard, not another store or network callback.
     */
    public ValidationSchemaStatus prepareInitialValidationSchema(io.tapstate.spi.store.CachePreparation original,
            MongoCacheDomain cache, Runnable local) {
        requireOpen(); Objects.requireNonNull(original); Objects.requireNonNull(cache); Objects.requireNonNull(local).run();
        if (original.authScope().authGeneration() != 1 || !clusterId.equals(original.authScope().clusterId())) throw MongoValidationSchema.refused();
        bindings.requireOriginalInitialPreparation(original);
        var operation = initialValidationSchemaOperation(original);
        try (var preparation = ValidationSchemaPreparation.open(connection.configurationSettings(), clusterId, operation, true, original,
                () -> { requireOpen(); local.run(); })) {
            var result = preparation.prepareInitial(cache);
            if (!result.ready() || result.initializedPipelines() != 0) throw MongoValidationSchema.refused();
            bindings.requireOriginalInitialPreparation(original); local.run(); return result;
        }
    }

    static java.util.UUID initialValidationSchemaOperation(io.tapstate.spi.store.CachePreparation original) {
        var coordinates = new Document("kind", "initial-validation-schema-v1").append("operationId", original.operationId())
                .append("scope", MongoValidationControlStore.scope(original.businessScope()));
        return java.util.UUID.nameUUIDFromBytes(coordinates.toJson().getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    /** CONFIG progress only; CACHE preparation remains an independently verified operation. */
    public record ValidationSchemaStatus(String operationId, boolean ready, long initializedPipelines) {}

    /** Own client and explicit methods; it deliberately exposes no ordinary authoring stores. */
    public static final class ValidationSchemaPreparation implements AutoCloseable {
        private static final com.mongodb.TransactionOptions TRANSACTION = com.mongodb.TransactionOptions.builder()
                .readConcern(ReadConcern.LOCAL).writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
        private final MongoConnection connection;
        private final MongoDatabase database;
        private final String clusterId;
        private final java.util.UUID operation;
        private final MongoStorageBindingStore bindings;
        private final PersistentKey configurationKey;
        private final io.tapstate.spi.store.CacheBusinessScope scope;
        private final java.time.Duration timeout;
        private final io.tapstate.spi.store.CachePreparation initial;
        private final Runnable local;
        private final io.tapstate.spi.store.StorageRecoveryCommands.Plan initialRecovery;
        private volatile boolean closed;

        private ValidationSchemaPreparation(MongoConnection connection, String clusterId, java.util.UUID operation, java.time.Duration timeout,
                io.tapstate.spi.store.CachePreparation initial, Runnable local, io.tapstate.spi.store.StorageRecoveryCommands.Plan initialRecovery) {
            this.connection = connection; this.database = connection.database(); this.clusterId = clusterId; this.operation = operation;
            this.configurationKey = new PersistentKey(database, clusterId, openingFacts(connection.client(), database).key());
            this.bindings = new MongoStorageBindingStore(connection.client(), database, configurationKey);
            this.scope = bindings.cachePreparation().orElseThrow(MongoValidationSchema::refused).businessScope();
            this.timeout = timeout;
            this.initial = initial; this.local = local;
            this.initialRecovery = initialRecovery;
        }

        private static ValidationSchemaPreparation open(MongoConnectionSettings settings, String clusterId, java.util.UUID operation, boolean first) {
            return open(settings, clusterId, operation, first, null, () -> {});
        }
        private static ValidationSchemaPreparation open(MongoConnectionSettings settings, String clusterId, java.util.UUID operation, boolean first,
                io.tapstate.spi.store.CachePreparation initial, Runnable local) {
            return open(settings, clusterId, operation, first, initial, local, null);
        }
        private static ValidationSchemaPreparation open(MongoConnectionSettings settings, String clusterId, java.util.UUID operation, boolean first,
                io.tapstate.spi.store.CachePreparation initial, Runnable local, io.tapstate.spi.store.StorageRecoveryCommands.Plan recovery) {
            Objects.requireNonNull(clusterId); Objects.requireNonNull(operation);
            var connection = MongoConnection.forConfiguration(settings);
            try {
                local.run(); connection.verifyConnectivity(); var handle = new ValidationSchemaPreparation(connection, clusterId, operation, settings.serverSelectionTimeout(), initial, local, recovery);
                if (initial == null) { handle.verifyOffline(); handle.begin(first); }
                else handle.initialConfiguration();
                return handle;
            } catch (RuntimeException | Error failure) { connection.close(); throw failure; }
        }

        private void begin(boolean first) {
            var prepared = transaction(session -> {
                requireOriginal(session);
                var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(database);
                var row = schemas.find(session, new Document("_id", "config")).first();
                if (!MongoValidationSchema.configurationHasValidation(database, row)) {
                    if (!first) throw MongoValidationSchema.refused();
                    ConfigurationVersion.advance(session, SystemCollections.CONFIGURATION_VERSION.on(database), connection.client());
                    MongoValidationSchema.requireAbsent(database, MongoValidationSchema.CONFIG);
                    if (SystemCollections.OPERATOR_GENERATIONS.on(database).find(session,
                            new Document("validationPreparation", new Document("$exists", true)))
                            .projection(new Document("_id", 0).append("found", new Document(LITERAL_STAGE, true))).limit(1).first() != null) throw MongoValidationSchema.refused();
                    // The original operation must still be able to settle under schema 1. Publishing
                    // PREPARING first would block both its completion and this marker backfill.
                    if (SystemCollections.OPERATOR_GENERATIONS.on(database).find(session,
                            new Document("phase", new Document("$nin", java.util.List.of("ACTIVE", "RETIRED"))))
                            .projection(new Document("_id", 0).append("found", new Document(LITERAL_STAGE, true))).limit(1).first() != null)
                        throw MongoValidationSchema.refused();
                    MongoValidationSchema.create(session, database, MongoValidationSchema.CONFIG);
                    var marker = MongoValidationSchema.configurationMarker(operation.toString(), "PREPARING", 0, scope);
                    if (schemas.updateOne(session, row, new Document("$set", MongoFirstClearingStopSchema.validationVersionUpdate(row)
                            .append("validation", marker)).append("$unset", new Document(MongoValidationSchema.AI_ONLY, ""))).getMatchedCount() != 1)
                        throw MongoValidationSchema.refused();
                    return marker;
                }
                return new Document(requireOperation(row));
            });
            if (MongoValidationSchema.queryIndexVersion(prepared) == 0) prepareQueryIndexes(prepared);
            MongoValidationSchema.verify(database, MongoValidationSchema.CONFIG);
        }

        private ValidationSchemaStatus initialConfiguration() {
            record Retained(ValidationSchemaStatus status, Document marker) { }
            var result = transaction(session -> {
                requireOriginal(session);
                var row = SystemCollections.SCHEMA_MIGRATIONS.on(database).find(session, new Document("_id", "config")).first();
                if (!MongoValidationSchema.configurationHasValidation(database, row)) {
                    if (SystemCollections.OPERATOR_GENERATIONS.on(database).find(session).projection(new Document("_id", 1)).limit(1).first() != null)
                        throw MongoValidationSchema.refused();
                    MongoValidationSchema.requireAbsent(database, MongoValidationSchema.CONFIG);
                    return null;
                }
                var marker = MongoValidationSchema.requireConfiguration(row, "READY");
                if (!scope.equals(MongoValidationSchema.scope(marker)) || marker.getLong("initializedPipelines") != 0) throw MongoValidationSchema.refused();
                return new Retained(new ValidationSchemaStatus(marker.getString("operationId"), true, 0), new Document(marker));
            });
            if (result != null && operation.toString().equals(result.status().operationId())
                    && MongoValidationSchema.queryIndexVersion(result.marker()) == 0) prepareQueryIndexes(result.marker());
            return result == null ? null : result.status();
        }

        /** Adds only declared read indexes under the existing preparation owner, outside data transactions. */
        private void prepareQueryIndexes(Document original) {
            for (var table : MongoValidationSchema.CONFIG) {
                for (var index : table.indexes()) if (MongoValidationSchema.queryIndex(index))
                    StoreIo.run(() -> IndexEnsure.ensure(database, table.on(database), index));
            }
            MongoValidationSchema.verifyQueryIndexes(database);
            transaction(session -> {
                requireOriginal(session);
                var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(database);
                var row = schemas.find(session, new Document("_id", "config")).first();
                var current = requireOperation(row);
                if (MongoValidationSchema.queryIndexVersion(current) == MongoValidationSchema.CURRENT_QUERY_INDEX_VERSION) return null;
                if (!original.equals(current)) throw MongoValidationSchema.refused();
                ConfigurationVersion.advance(session, SystemCollections.CONFIGURATION_VERSION.on(database), connection.client());
                if (schemas.updateOne(session, new Document("_id", "config").append("validation", current),
                        new Document("$set", new Document("validation." + MongoValidationSchema.QUERY_INDEX_VERSION,
                                MongoValidationSchema.CURRENT_QUERY_INDEX_VERSION))).getMatchedCount() != 1)
                    throw MongoValidationSchema.refused();
                return null;
            });
        }

        private ValidationSchemaStatus prepareInitial(MongoCacheDomain cache) {
            var retained = initialConfiguration();
            cache.requireRecoveryTarget(bindings.load().orElseThrow(MongoValidationSchema::refused));
            if (retained != null) {
                // A completed explicit recovery may have replaced the CACHE schema operation. This
                // path only verifies that published result; it never adopts or creates missing facts.
                MongoValidationSchema.requireReady(database, true);
                cache.verifyValidationReady(initial, retained.operationId());
                cache.verifyBusinessReady(scope); local.run(); return retained;
            }
            cache.resumeValidationSchema(initial, operation.toString());
            try { cache.verifyBusinessReady(scope); }
            catch (TapstateException notReady) {
                // Original controlled creation still arbitrates birth and refuses lost READY facts.
                // A failed read is not the authority to initialize a replacement.
                cache.prepareInitialBusiness(initial, local);
            }
            verifyOffline(); cache.prepareValidationSchema(initial, operation.toString());
            var result = transaction(session -> {
                requireOriginal(session);
                var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(database);
                var row = schemas.find(session, new Document("_id", "config")).first();
                if (!MongoValidationSchema.configurationHasValidation(database, row)) {
                    ConfigurationVersion.advance(session, SystemCollections.CONFIGURATION_VERSION.on(database), connection.client());
                    if (SystemCollections.OPERATOR_GENERATIONS.on(database).find(session).projection(new Document("_id", 1)).limit(1).first() != null)
                        throw MongoValidationSchema.refused();
                    MongoValidationSchema.requireAbsent(database, MongoValidationSchema.CONFIG);
                    MongoValidationSchema.create(session, database, MongoValidationSchema.CONFIG);
                    var marker = MongoValidationSchema.configurationMarker(operation.toString(), "READY", 0, scope);
                    if (schemas.updateOne(session, row, new Document("$set", MongoFirstClearingStopSchema.validationVersionUpdate(row).append("validation", marker)).append("$unset", new Document(MongoValidationSchema.AI_ONLY, ""))).getMatchedCount() != 1)
                        throw MongoValidationSchema.refused();
                    return status(marker);
                }
                var marker = requireOperation(row);
                if (!"READY".equals(marker.get("phase")) || marker.getLong("initializedPipelines") != 0) throw MongoValidationSchema.refused();
                return status(marker);
            });
            MongoValidationSchema.requireReady(database, true); cache.verifyBusinessReady(scope); local.run(); return result;
        }

        /** Bounded original-operation progress; missing markers cannot be silently counted as unprocessed. */
        public ValidationSchemaStatus advance(int maximumPipelines) {
            if (maximumPipelines < 1 || maximumPipelines > 20) throw new IllegalArgumentException("maintenance batch must contain 1 to 20 Pipelines");
            verifyOffline();
            MongoValidationSchema.verify(database, MongoValidationSchema.CONFIG);
            ValidationSchemaStatus result;
            int remaining = maximumPipelines;
            do {
                var generation = java.util.UUID.randomUUID();
                result = transaction(session -> {
                    requireOriginal(session); var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(database);
                    var row = schemas.find(session, new Document("_id", "config")).first(); var marker = requireOperation(row);
                    if ("READY".equals(marker.get("phase"))) return status(marker);
                    ConfigurationVersion.advanceValidationPreparation(session, SystemCollections.CONFIGURATION_VERSION.on(database), operation.toString(), connection.client());
                    var mappings = SystemCollections.OPERATOR_GENERATIONS.on(database);
                    long initialized = marker.getLong("initializedPipelines");
                    if (mappings.countDocuments(session, new Document("validationPreparation", new Document("$exists", true))) != initialized)
                        throw MongoValidationSchema.unreadable("initialized-pipelines");
                    var missing = new Document("validationPreparation", new Document("$exists", false));
                    var initial = MongoValidationPreparationFacts.encode(new MongoValidationPreparationFacts.State(generation, 0,
                            MongoValidationPreparationFacts.Phase.UNASSIGNED, null, null, null));
                    long changed = mappings.updateOne(session, new Document(missing).append("phase", "ACTIVE"),
                            new Document("$set", new Document("validationPreparation", initial))).getMatchedCount();
                    if (changed == 0) {
                        var retired = MongoValidationPreparationFacts.encode(new MongoValidationPreparationFacts.State(generation, 0,
                                MongoValidationPreparationFacts.Phase.CLOSED, null, operation, null));
                        changed = mappings.updateOne(session, new Document(missing).append("phase", "RETIRED"),
                                new Document("$set", new Document("validationPreparation", retired))).getMatchedCount();
                    }
                    String phase;
                    if (changed == 0) {
                        if (mappings.find(session, missing).projection(new Document("_id", 0).append("found", new Document(LITERAL_STAGE, true))).limit(1).first() != null)
                            throw MongoValidationSchema.refused();
                        phase = "READY";
                    } else {
                        if (initialized == Long.MAX_VALUE - 1) throw MongoValidationSchema.unreadable("initialized-pipelines");
                        initialized++; phase = "PREPARING";
                    }
                    var next = MongoValidationSchema.configurationMarker(operation.toString(), phase, initialized, scope);
                    if (schemas.updateOne(session, new Document("_id", "config").append("installedVersion", row.getInteger("installedVersion")).append("validation", marker),
                            new Document("$set", new Document("validation", next))).getMatchedCount() != 1) throw MongoValidationSchema.refused();
                    return status(next);
                });
            } while (!result.ready() && --remaining > 0);
            return result;
        }

        public void prepareCache(MongoCacheDomain cache) {
            transaction(session -> { requireOriginal(session); requireOperation(SystemCollections.SCHEMA_MIGRATIONS.on(database)
                    .find(session, new Document("_id", "config")).first()); return null; });
            var original = bindings.load().orElseThrow(MongoValidationSchema::refused);
            var expected = bindings.cachePreparation().orElseThrow(MongoValidationSchema::refused);
            cache.requireRecoveryTarget(original);
            cache.prepareValidationSchema(expected, operation.toString());
            transaction(session -> { requireOriginal(session); requireOperation(SystemCollections.SCHEMA_MIGRATIONS.on(database)
                    .find(session, new Document("_id", "config")).first()); return null; });
        }

        private void verifyOffline() {
            boolean complete = transaction(session -> {
                requireOriginal(session); var row = SystemCollections.SCHEMA_MIGRATIONS.on(database).find(session, new Document("_id", "config")).first();
                if (!MongoValidationSchema.configurationHasValidation(database, row)) return false;
                return "READY".equals(requireOperation(row).get("phase"));
            });
            var original = bindings.load().orElseThrow(MongoValidationSchema::refused);
            var preparation = bindings.cachePreparation().orElseThrow(MongoValidationSchema::refused);
            try (var cache = MongoCacheDomain.connect(original.cache(), timeout, "validation-schema-maintenance")) {
                cache.requireRecoveryTarget(original);
                cache.verifyValidationMaintenance(preparation, operation.toString(), complete);
            }
        }

        private Document requireOperation(Document row) {
            if (!MongoValidationSchema.configurationHasValidation(database, row)) throw MongoValidationSchema.unreadable("version");
            var marker = MongoValidationSchema.configurationMarker(row);
            if (!operation.toString().equals(marker.get("operationId")) || !scope.equals(MongoValidationSchema.scope(marker))) throw MongoValidationSchema.refused();
            return marker;
        }

        private void requireOriginal(com.mongodb.client.ClientSession session) {
            if (initialRecovery != null) {
                var row = SystemCollections.STORAGE_RECOVERY.on(database).find(session, new Document("_id", CLUSTER_ROW_ID)).first();
                if (row == null || MongoStorageRecoveryCommands.pending(row).filter(initialRecovery::equals).isEmpty()) throw MongoCachePipelineAccess.fenced();
                MongoInitialOpRecovery.requireManifest(connection.client(), session, database, bindings,
                        new MongoConfigurationArtifactStore(connection.client(), database, configurationKey),
                        initialRecovery.originalScope(), initialRecovery.manifest(), true);
            } else if (initial != null) bindings.requireOriginalInitialPreparation(session, initial);
            var identity = SystemCollections.CONFIG_CLUSTER_IDENTITY.on(database).find(session, new Document("_id", CLUSTER_ROW_ID)).first();
            if (identity == null || !clusterId.equals(identity.get("clusterId")) || !LAYOUT.equals(identity.get(LAYOUT_ID_FIELD))
                    || !bindings.cachePreparationForTransaction(session).map(value -> scope.equals(value.businessScope())).orElse(false)) throw MongoValidationSchema.refused();
        }

        private ValidationSchemaStatus status(Document marker) {
            return new ValidationSchemaStatus(operation.toString(), "READY".equals(marker.get("phase")), marker.getLong("initializedPipelines"));
        }

        private <T> T transaction(java.util.function.Function<com.mongodb.client.ClientSession, T> action) {
            if (closed) throw MongoValidationSchema.refused();
            return StoreIo.call(() -> { try (var session = connection.client().startSession()) {
                local.run();
                var answer = session.withTransaction(() -> {
                    if (closed) throw MongoValidationSchema.refused(); local.run(); var result = action.apply(session); local.run(); return result;
                }, TRANSACTION);
                local.run(); return answer;
            } });
        }

        @Override public void close() { if (!closed) { closed = true; connection.close(); } }
    }

    public io.tapstate.spi.store.RetrySettingsStore retrySettings() {
        requireOpen();
        return new MongoRetrySettingsStore(connection.database(), clusterId, this::requireOpen);
    }

    public io.tapstate.spi.store.AiProviderSettingsStore aiProviderSettings() {
        requireOpen();
        return new MongoConfigurationAiProviderSettingsStore(connection.client(), connection.database(), clusterId,
                configurationKey, this::requireOpen, openedWithAiOnlySchema);
    }

    public ArtifactStore artifacts() {
        return artifacts;
    }

    public boolean mayReadSharedSource(String pipeline, String source) {
        requireOpen();
        return artifacts.mayReadSharedSource(pipeline, source);
    }

    public CatalogStore catalog() {
        return catalog;
    }

    public PipelineLayoutStore layouts() {
        return layouts;
    }

    public RequiredNoteStore requiredNotes() {
        return requiredNotes;
    }

    /** Durable references are read from one CONFIG snapshot before the member unlinks a local JAR. */
    public java.util.Set<String> retainedConnectorArtifacts() {
        requireOpen();
        var database = connection.database();
        return new MongoReadBudget(java.time.Duration.ofSeconds(5)).transaction(connection.client(), session -> {
            var hashes = new java.util.HashSet<String>();
            MongoPipelineIntentStore.addRetainedArtifactHashes(session, database, hashes);
            MongoCaptureStatePreparations.addRetainedArtifactHashes(session, database, hashes);
            requiredNotes.addRetainedArtifactHashes(session, hashes);
            return java.util.Set.copyOf(hashes);
        });
    }

    public record StartSnapshot(io.tapstate.core.model.PipelineResource pipeline, PipelineStateMapping mapping,
            PipelinePreparation preparation, Optional<io.tapstate.spi.store.PipelineIntentSnapshot> intent,
            boolean completedStopClear) {
        public StartSnapshot(io.tapstate.core.model.PipelineResource pipeline, PipelineStateMapping mapping,
                PipelinePreparation preparation, Optional<io.tapstate.spi.store.PipelineIntentSnapshot> intent) {
            this(pipeline, mapping, preparation, intent, false);
        }
    }

    /** Definition, state generation, and previous intent from one CONFIG snapshot. */
    public Optional<StartSnapshot> startSnapshot(String pipelineId) {
        requireOpen();
        var client = connection.client();
        var database = connection.database();
        if (!MongoValidationClaimObservation.lacksSnapshotRead(client)) {
            var captured = StoreIo.call(() -> readFastStartEntry(database, pipelineId));
            if (captured.isPresent()) return captured;
        }
        return StoreIo.call(() -> {
            try (var session = client.startSession()) {
                return session.withTransaction(() -> {
                    var resource = artifacts.getInTransaction(session, pipelineId);
                    if (resource.isEmpty() || !(resource.orElseThrow() instanceof io.tapstate.core.model.PipelineResource pipeline))
                        return Optional.empty();
                    var key = new Document("_id", pipelineId);
                    var mapping = SystemCollections.OPERATOR_GENERATIONS.on(database).find(session, key).first();
                    var preparation = MongoPipelinePreparationFacts.decode(pipelineId, mapping, clusterId);
                    var intent = new MongoPipelineIntentStore(client, database, clusterId, bindings)
                            .loadRetainedInTransaction(session, pipelineId);
                    boolean cleared = mapping != null && intent.filter(
                            snapshot -> MongoPipelinePreparationFacts.completedStopClear(mapping, preparation, snapshot)).isPresent();
                    return Optional.of(new StartSnapshot(pipeline, MongoPipelineStateMappings.decode(pipelineId, mapping),
                            preparation, intent, cleared));
                }, com.mongodb.TransactionOptions.builder().readConcern(com.mongodb.ReadConcern.SNAPSHOT)
                        .writeConcern(com.mongodb.WriteConcern.MAJORITY.withJournal(true)).build());
            }
        });
    }

    private Optional<StartSnapshot> readFastStartEntry(MongoDatabase database, String pipelineId) {
        var stages = MongoStartConfigRead.root();
        MongoStartConfigRead.addArtifacts(stages, List.of(pipelineId));
        stages.add(MongoValidationClaimObservation.lookup(SystemCollections.OPERATOR_GENERATIONS, MAPPING_SLOT, pipelineId, null));
        stages.add(MongoValidationClaimObservation.lookup(SystemCollections.PIPELINE_INTENTS, INTENT_SLOT, pipelineId, null));
        var snapshot = MongoStartConfigRead.snapshot(database, stages);
        var resource = artifacts.capturedStartDefinition(snapshot, pipelineId);
        if (resource.isEmpty() || !(resource.orElseThrow() instanceof io.tapstate.core.model.PipelineResource pipeline))
            return Optional.empty();
        var mapping = MongoStartConfigRead.row(snapshot, MAPPING_SLOT, pipelineId);
        var rawIntent = snapshot.getList(INTENT_SLOT, Document.class);
        var intent = MongoStartConfigRead.row(snapshot, INTENT_SLOT, pipelineId);
        if (mapping.isEmpty() || (!rawIntent.isEmpty() && intent.isEmpty())) return Optional.empty();
        var row = mapping.orElseThrow();
        var prepared = MongoPipelinePreparationFacts.decode(pipelineId, row, clusterId);
        var decoder = new MongoPipelineIntentStore(connection.client(), database, clusterId, bindings);
        var decodedIntent = intent.map(decoder::decode);
        boolean cleared = decodedIntent.filter(
                intentSnapshot -> MongoPipelinePreparationFacts.completedStopClear(row, prepared, intentSnapshot)).isPresent();
        return Optional.of(new StartSnapshot(pipeline, MongoPipelineStateMappings.decode(pipelineId, row),
                prepared, decodedIntent, cleared));
    }

    public Optional<ArtifactStore.ReadableInventory> startPlanningInventory(
            io.tapstate.core.model.PipelineResource pipeline, CacheBusinessScope expected) {
        requireOpen();
        return artifacts.capturedStartInventory(pipeline, expected);
    }

    public Optional<io.tapstate.spi.store.CapturePreparation> startPlanningCapture(
            io.tapstate.spi.store.PipelineIntentScope original, CacheBusinessScope expected, String capture) {
        requireOpen();
        var client = connection.client();
        if (MongoValidationClaimObservation.lacksSnapshotRead(client))
            return capturePreparations().read(expected, capture);
        var id = MongoCapturePreparationFacts.id(expected, capture);
        return StoreIo.call(() -> {
            var stages = MongoStartConfigRead.root();
            MongoStartConfigRead.addBinding(stages);
            String pipeline = original.pipelineId();
            stages.add(MongoValidationClaimObservation.lookup(SystemCollections.OPERATOR_GENERATIONS, MAPPING_SLOT, pipeline, null));
            stages.add(MongoValidationClaimObservation.lookup(SystemCollections.PIPELINES, PIPELINE_SLOT, pipeline, new Document("_id", 1)));
            stages.add(MongoValidationClaimObservation.lookup(SystemCollections.CAPTURE_PREPARATIONS, "capture", id, null));
            var snapshot = MongoStartConfigRead.snapshot(connection.database(), stages);
            if (MongoStartConfigRead.binding(snapshot, bindings, expected).isEmpty()) throw startIntentFenced();
            var mapping = MongoStartConfigRead.row(snapshot, MAPPING_SLOT, pipeline);
            if (mapping.isEmpty() || MongoStartConfigRead.row(snapshot, PIPELINE_SLOT, pipeline).isEmpty()) throw startIntentFenced();
            var current = MongoPipelineStateMappings.decode(pipeline, mapping.orElseThrow());
            if (current.phase() != PipelineStateMapping.Phase.ACTIVE || current.stateGeneration() != original.stateGeneration())
                throw startIntentFenced();
            var result = MongoStartConfigRead.row(snapshot, "capture", id);
            if (result.isEmpty() && !snapshot.getList("capture", Document.class).isEmpty())
                return capturePreparations().read(expected, capture);
            return result.map(MongoCapturePreparationFacts::available);
        });
    }

    private static TapstateException startIntentFenced() {
        return new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
    }

    public record PipelineDisplayHeader(PipelineStateMapping mapping, PipelinePreparation preparation,
            Optional<io.tapstate.core.lifecycle.DesiredState> desired,
            Optional<TapstateException> intentFailure, boolean recovering, Optional<IoError> startFailure,
            long intentRevision, Map<String, String> startFailureParams, boolean completedStopClear, boolean unprovenStopClear,
            io.tapstate.core.lifecycle.ObservationFailure startAdmissionFailure) {
        public PipelineDisplayHeader {
            startFailureParams = Map.copyOf(startFailureParams);
        }

        public PipelineDisplayHeader(PipelineStateMapping mapping, PipelinePreparation preparation,
                Optional<io.tapstate.core.lifecycle.DesiredState> desired, Optional<TapstateException> intentFailure,
                boolean recovering, Optional<IoError> startFailure, long intentRevision,
                Map<String, String> startFailureParams, boolean completedStopClear, boolean unprovenStopClear) {
            this(mapping, preparation, desired, intentFailure, recovering, startFailure, intentRevision,
                    startFailureParams, completedStopClear, unprovenStopClear, null);
        }

        public PipelineDisplayHeader(PipelineStateMapping mapping, PipelinePreparation preparation,
                Optional<io.tapstate.core.lifecycle.DesiredState> desired, Optional<TapstateException> intentFailure,
                boolean recovering, Optional<IoError> startFailure, long intentRevision,
                Map<String, String> startFailureParams, boolean completedStopClear) {
            this(mapping, preparation, desired, intentFailure, recovering, startFailure, intentRevision,
                    startFailureParams, completedStopClear, false, null);
        }

        public PipelineDisplayHeader(PipelineStateMapping mapping, PipelinePreparation preparation,
                Optional<io.tapstate.core.lifecycle.DesiredState> desired, Optional<TapstateException> intentFailure,
                boolean recovering, Optional<IoError> startFailure, long intentRevision) {
            this(mapping, preparation, desired, intentFailure, recovering, startFailure, intentRevision, Map.of(), false);
        }

        public PipelineDisplayHeader(PipelineStateMapping mapping, PipelinePreparation preparation,
                Optional<io.tapstate.core.lifecycle.DesiredState> desired, Optional<TapstateException> intentFailure, boolean recovering) {
            this(mapping, preparation, desired, intentFailure, recovering, Optional.empty(), 0);
        }
    }

    /** Batch display headers use one CONFIG snapshot and retain the original intent validation. */
    public Map<String, PipelineDisplayHeader> pipelineDisplayHeaders(List<String> ids, boolean includeIntents) {
        return pipelineDisplayHeaders(ids, includeIntents, null);
    }

    /** Reads intents here only when the catalog can finish without a CACHE read and a second CONFIG snapshot. */
    public Map<String, PipelineDisplayHeader> pipelineDisplayHeadersBeforeCache(List<String> ids, CacheBusinessScope cache) {
        return pipelineDisplayHeaders(ids, true, Objects.requireNonNull(cache));
    }

    /** Rechecks the CACHE scopes and reads the current intents for the whole catalog page in one CONFIG snapshot. */
    public Map<String, PipelineDisplayHeader> pipelineDisplayHeadersAfterCache(
            List<String> page, List<String> cacheIds, Map<String, PipelineDisplayHeader> before) {
        return withDisplaySnapshot((session, database) -> {
            var singleton = readSingletonDisplayAfterCache(session, database, page, cacheIds, before);
            if (singleton.isPresent()) return singleton.orElseThrow();
            var mappings = readDisplayMappings(session, database, displayIds(cacheIds));
            // Unprepared and retiring pipelines had no CACHE read. Keep their original mapping and preparation.
            before.forEach((id, header) -> {
                if (header.mapping().phase() == PipelineStateMapping.Phase.RETIRING
                        || header.preparation().phase() != PipelinePreparation.Phase.COMPLETE) {
                    mappings.put(id, new DisplayMapping(null, header.mapping(), header.preparation(), header.recovering()));
                }
            });
            return readDisplayIntents(session, database, mappings, displayIds(page), true);
        });
    }

    private Optional<Map<String, PipelineDisplayHeader>> readSingletonDisplayAfterCache(
            ClientSession session, MongoDatabase database, List<String> page, List<String> cacheIds,
            Map<String, PipelineDisplayHeader> before) {
        if (page.size() != 1 || !page.equals(cacheIds) || !MongoReadBudget.supportsSnapshotReads(connection.client()))
            return Optional.empty();
        String id = page.getFirst();
        var original = before.get(id);
        if (id == null || id.length() > 4096 || original == null
                || original.mapping().phase() != PipelineStateMapping.Phase.ACTIVE
                || original.preparation().phase() != PipelinePreparation.Phase.COMPLETE) return Optional.empty();
        var row = SystemCollections.PIPELINES.on(database).aggregate(session, singletonDisplayStages(id, database)).first();
        if (row == null || !id.equals(row.get("_id"))) return Optional.empty();
        var facts = singletonDisplayFacts(row, id);
        if (facts.isEmpty()) return Optional.empty();
        var captured = facts.orElseThrow();
        var display = displayMapping(id, captured.mapping());
        if (display == null) return Optional.empty();
        var scope = singletonDisplayScope(session, database, row, captured);
        var reader = new MongoPipelineIntentStore(connection.client(), database, clusterId, bindings);
        var header = readDisplayHeader(display.row(), display.mapping(), display.preparation(), display.recovering(),
                captured.intent(), scope, reader);
        return Optional.of(Map.of(id, header));
    }

    private static List<Document> singletonDisplayStages(String id, MongoDatabase database) {
        var stages = new java.util.ArrayList<Document>();
        stages.add(new Document(MATCH_STAGE, new Document("_id", id)));
        stages.add(new Document(LIMIT_STAGE, 2));
        stages.add(new Document(PROJECT_STAGE, new Document("_id", 1)));
        stages.add(MongoStartConfigRead.boundedLookup(SystemCollections.OPERATOR_GENERATIONS, MAPPING_SLOT, id));
        stages.add(MongoStartConfigRead.boundedLookup(SystemCollections.PIPELINE_INTENTS, INTENT_SLOT, id));
        stages.add(MongoStartConfigRead.boundedSingleton(SystemCollections.CONFIG_CLUSTER_IDENTITY, IDENTITY_SLOT));
        stages.add(MongoStartConfigRead.boundedSingleton(SystemCollections.STORAGE_SETUP, SETUP_SLOT));
        stages.add(MongoStartConfigRead.boundedSingleton(SystemCollections.STORAGE_BINDING, BINDING_SLOT));
        stages.add(MongoStartConfigRead.boundedSingleton(SystemCollections.STORAGE_RECOVERY, RECOVERY_SLOT));
        var sourceId = new Document("$arrayElemAt", List.of("$binding.value.defaultSourceId", 0));
        stages.add(displayAuthorityLookup(SystemCollections.SOURCES, SOURCE_SLOT, sourceId, false));
        var version = new Document("$arrayElemAt", List.of("$identity.value.bindingVersion", 0));
        stages.add(displayAuthorityLookup(SystemCollections.PDK_NOTE_SCOPES, GLOBAL_SLOT,
                new Document(BINDING_VERSION_FIELD, version).append("namespace", "pdk.global-state"), false));
        // The root and this collision lookup share the Pipeline collection's historical collation.
        stages.add(displayAuthorityLookup(SystemCollections.PIPELINES, SOURCE_COLLISION_SLOT, sourceId, true));
        for (var table : DISPLAY_FOREIGN_KINDS) stages.add(MongoBindingReadFacts.occupancy(table.on(database)));
        return stages;
    }

    private static Document displayAuthorityLookup(SystemCollections table, String field, Object id, boolean presence) {
        Document projection = presence ? new Document("_id", 0).append("present", new Document(LITERAL_STAGE, true))
                : new Document(VALUE_FIELD, MongoStartConfigRead.boundedValue());
        return new Document("$lookup", new Document("from", table.collectionName()).append("as", field)
                .append("let", new Document("id", id)).append(PIPELINE_SLOT, List.of(
                        new Document(MATCH_STAGE, new Document(EXPRESSION_STAGE, new Document("$eq", List.of("$_id", "$$id")))),
                        new Document(LIMIT_STAGE, presence ? 1 : 2), new Document(PROJECT_STAGE, projection))));
    }

    private record SingletonDisplayFacts(Document mapping, Document intent, Document identity, Document setup,
            Document binding, Document recovery, Document source, Document global, String sourceId) {
        @Override public String toString() { return "SingletonDisplayFacts[redacted]"; }
    }

    private static Optional<SingletonDisplayFacts> singletonDisplayFacts(Document row, String id) {
        var mapping = MongoStartConfigRead.boundedRow(row, MAPPING_SLOT, id);
        var intent = MongoStartConfigRead.boundedRow(row, INTENT_SLOT, id);
        var identity = MongoStartConfigRead.boundedRow(row, IDENTITY_SLOT, CLUSTER_ROW_ID);
        var setup = MongoStartConfigRead.boundedRow(row, SETUP_SLOT, CLUSTER_ROW_ID);
        var binding = MongoStartConfigRead.boundedRow(row, BINDING_SLOT, CLUSTER_ROW_ID);
        var recovery = MongoStartConfigRead.boundedRow(row, RECOVERY_SLOT, CLUSTER_ROW_ID);
        if (mapping == null || intent == null || identity == null || setup == null || binding == null || recovery == null)
            return Optional.empty();
        if (!(binding.get("defaultSourceId") instanceof String sourceId)
                || !(identity.get(BINDING_VERSION_FIELD) instanceof Long version)) return Optional.empty();
        var source = MongoStartConfigRead.boundedRow(row, SOURCE_SLOT, sourceId);
        var global = MongoStartConfigRead.boundedRow(row, GLOBAL_SLOT,
                new Document(BINDING_VERSION_FIELD, version).append("namespace", "pdk.global-state"));
        if (source == null || global == null) return Optional.empty();
        return Optional.of(new SingletonDisplayFacts(mapping, intent, identity, setup, binding, recovery, source, global, sourceId));
    }

    private DisplayIntentScope singletonDisplayScope(ClientSession session, MongoDatabase database, Document row,
            SingletonDisplayFacts facts) {
        try {
            boolean conflict = !row.getList(SOURCE_COLLISION_SLOT, Document.class).isEmpty();
            for (var table : DISPLAY_FOREIGN_KINDS) {
                if (!conflict && !row.getList(table.collectionName(), Document.class).isEmpty())
                    conflict = table.on(database).find(session, new Document("_id", facts.sourceId())).first() != null;
            }
            var audited = bindings.auditedObservationFacts(facts.identity(), facts.setup(), facts.binding(), facts.recovery(),
                    facts.source(), facts.global(), conflict);
            return new DisplayIntentScope(Optional.of(audited.preparation()), null);
        } catch (TapstateException malformed) {
            if (malformed.code() != IoError.DOCUMENT_UNREADABLE) throw malformed;
            return new DisplayIntentScope(Optional.empty(), malformed);
        }
    }

    private Map<String, PipelineDisplayHeader> pipelineDisplayHeaders(
            List<String> ids, boolean includeIntents, CacheBusinessScope deferIntentsFor) {
        if (ids.isEmpty()) {
            requireOpen();
            return Map.of();
        }
        var filter = displayIds(ids);
        return withDisplaySnapshot((session, database) -> {
            var mappings = readDisplayMappings(session, database, filter);
            boolean readIntents = includeIntents && (deferIntentsFor == null
                    || mappings.values().stream().noneMatch(mapping -> mapping.readableFrom(deferIntentsFor)));
            return readDisplayIntents(session, database, mappings, filter, readIntents);
        });
    }

    private Map<String, PipelineDisplayHeader> withDisplaySnapshot(
            BiFunction<ClientSession, MongoDatabase, Map<String, PipelineDisplayHeader>> read) {
        requireOpen();
        var client = connection.client();
        var database = connection.database();
        return StoreIo.call(() -> {
            if (MongoReadBudget.supportsSnapshotReads(client)) {
                try (var session = client.startSession(com.mongodb.ClientSessionOptions.builder().snapshot(true).build())) {
                    return read.apply(session, database);
                }
            }
            try (var session = client.startSession()) {
                return session.withTransaction(() -> read.apply(session, database),
                        TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
                                .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build());
            }
        });
    }

    private static Document displayIds(List<String> ids) {
        return new Document("_id", new Document("$in", ids));
    }

    private Map<String, PipelineDisplayHeader> readDisplayIntents(
            ClientSession session, MongoDatabase database, Map<String, DisplayMapping> mappings,
            Document filter, boolean includeIntents) {
        var intentsById = new java.util.HashMap<String, Document>();
        if (includeIntents) {
            for (var row : SystemCollections.PIPELINE_INTENTS.on(database).find(session, filter)) {
                intentsById.put(row.getString("_id"), row);
            }
        }
        var intentScope = intentsById.isEmpty()
                ? new DisplayIntentScope(Optional.empty(), null) : readDisplayIntentScope(session);
        var intentReader = new MongoPipelineIntentStore(connection.client(), database, clusterId, bindings);
        var result = new java.util.HashMap<String, PipelineDisplayHeader>();
        mappings.forEach((id, display) -> result.put(id, readDisplayHeader(display.row(), display.mapping(),
                display.preparation(), display.recovering(), intentsById.get(id), intentScope, intentReader)));
        return Map.copyOf(result);
    }

    private Map<String, DisplayMapping> readDisplayMappings(ClientSession session, MongoDatabase database, Document filter) {
        var combined = readDisplayMappingBatch(session, database, filter);
        return combined.orElseGet(() -> readDisplayMappingsIndividually(session, database, filter));
    }

    /** Only exact requested IDs can share predicates across collections with different collations. */
    private Optional<Map<String, DisplayMapping>> readDisplayMappingBatch(
            ClientSession session, MongoDatabase database, Document filter) {
        if (!MongoReadBudget.supportsSnapshotReads(connection.client())) return Optional.empty();
        var ids = filter.get("_id", Document.class).getList("$in", String.class);
        if (ids.stream().anyMatch(Objects::isNull)
                || ids.stream().mapToLong(id -> 3L * id.length()).sum() > 16 * 1024) return Optional.empty();
        var stages = List.of(new Document(MATCH_STAGE, filter), new Document(PROJECT_STAGE, new Document("_id", 1)),
                new Document(PROJECT_STAGE, new Document("_id", new Document("$cond", List.of(
                        new Document("$lte", List.of(new Document("$bsonSize", "$$ROOT"), 16 * 1024)), "$_id", false)))),
                new Document("$lookup", new Document("from", SystemCollections.OPERATOR_GENERATIONS.collectionName())
                        .append("let", new Document("id", "$_id")).append("as", MAPPING_SLOT)
                        .append(PIPELINE_SLOT, List.of(new Document(MATCH_STAGE, new Document(EXPRESSION_STAGE,
                                new Document("$eq", List.of("$_id", "$$id")))), new Document(LIMIT_STAGE, 2),
                                new Document(PROJECT_STAGE, new Document("_id", 0)
                                        .append(VALUE_FIELD, MongoStartConfigRead.boundedValue()))))));
        var selected = new java.util.LinkedHashMap<String, Document>();
        try (var rows = SystemCollections.PIPELINES.on(database).aggregate(session, stages).batchSize(200).iterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                if (!(row.get("_id") instanceof String id) || !ids.contains(id)) return Optional.empty();
                var mappings = row.getList(MAPPING_SLOT, Document.class);
                if (mappings.isEmpty()) continue;
                if (mappings.size() != 1 || !(mappings.getFirst().get(VALUE_FIELD) instanceof Document mapping)
                        || !id.equals(mapping.get("_id"))) return Optional.empty();
                selected.put(id, mapping);
            }
        }
        // Keep the original missing/ambiguous-ID and malformed-row behavior on the fallback path.
        if (selected.isEmpty()) return Optional.empty();
        var result = new java.util.HashMap<String, DisplayMapping>();
        selected.forEach((id, row) -> {
            var display = displayMapping(id, row);
            if (display != null) result.put(id, display);
        });
        return Optional.of(result);
    }

    private Map<String, DisplayMapping> readDisplayMappingsIndividually(ClientSession session, MongoDatabase database, Document filter) {
        var definitions = SystemCollections.PIPELINES.on(database).find(session, filter)
                .projection(new Document("_id", 1)).map(row -> row.getString("_id"))
                .into(new java.util.HashSet<String>());
        var result = new java.util.HashMap<String, DisplayMapping>();
        for (var row : SystemCollections.OPERATOR_GENERATIONS.on(database).find(session, filter)) {
            String id = row.getString("_id");
            if (!definitions.contains(id)) continue;
            var display = displayMapping(id, row);
            if (display != null) result.put(id, display);
        }
        return result;
    }

    private DisplayMapping displayMapping(String id, Document row) {
        var mapping = MongoPipelineStateMappings.decode(id, row);
        if (mapping.phase() != PipelineStateMapping.Phase.ACTIVE
                && mapping.phase() != PipelineStateMapping.Phase.RETIRING) return null;
        var preparation = MongoPipelinePreparationFacts.decode(id, row, clusterId);
        return new DisplayMapping(row, mapping, preparation, row.containsKey("cacheRecovery"));
    }

    private record DisplayMapping(Document row, PipelineStateMapping mapping, PipelinePreparation preparation,
            boolean recovering) {
        boolean readableFrom(CacheBusinessScope cache) {
            if (mapping.phase() != PipelineStateMapping.Phase.ACTIVE
                    || recovering || preparation.phase() != PipelinePreparation.Phase.COMPLETE) return false;
            var scope = preparation.scope();
            return cache.clusterId().equals(scope.clusterId()) && cache.bindingVersion() == scope.bindingVersion()
                    && cache.cacheIncarnation().equals(scope.cacheIncarnation());
        }
    }

    private record DisplayIntentScope(Optional<CachePreparation> preparation, TapstateException failure) {
        void requireMatches(io.tapstate.spi.store.PipelineIntentScope scope) {
            var expected = new CacheBusinessScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation());
            if (preparation.map(CachePreparation::businessScope).filter(expected::equals).isEmpty())
                throw MongoPipelineIntentStore.unreadable();
        }
    }

    private DisplayIntentScope readDisplayIntentScope(ClientSession session) {
        try {
            return new DisplayIntentScope(bindings.cachePreparationForDisplay(session), null);
        } catch (TapstateException malformed) {
            if (malformed.code() != IoError.DOCUMENT_UNREADABLE) throw malformed;
            return new DisplayIntentScope(Optional.empty(), malformed);
        }
    }

    private PipelineDisplayHeader readDisplayHeader(Document row, PipelineStateMapping mapping, PipelinePreparation preparation,
            boolean recovering, Document intent, DisplayIntentScope scope, MongoPipelineIntentStore reader) {
        if (intent == null) return new PipelineDisplayHeader(mapping, preparation, Optional.empty(), Optional.empty(), recovering);
        try {
            if (scope.failure() != null) throw scope.failure();
            var snapshot = reader.decode(intent);
            scope.requireMatches(snapshot.scope());
            boolean sameGeneration = snapshot.scope().stateGeneration() == mapping.stateGeneration();
            if (snapshot.deleted() || (row == null && !sameGeneration)) {
                return new PipelineDisplayHeader(mapping, preparation, Optional.empty(), Optional.empty(), recovering);
            }
            if (mapping.phase() == PipelineStateMapping.Phase.RETIRING) {
                return new PipelineDisplayHeader(mapping, preparation, Optional.of(snapshot.desired()), Optional.empty(), recovering);
            }
            var code = sameGeneration
                    ? MongoPipelineIntentStore.startFailure(intent) : Optional.<IoError>empty();
            var params = code.map(value -> MongoPipelineIntentStore.startFailureParams(intent, value)).orElseGet(Map::of);
            var firstClear = firstClearingStopEnabled && sameGeneration
                    && preparation.phase() != PipelinePreparation.Phase.COMPLETE
                    ? MongoPipelineIntentStore.firstClear(row, snapshot).orElse(null) : null;
            return new PipelineDisplayHeader(mapping, preparation, Optional.of(snapshot.desired()), Optional.empty(), recovering,
                    code, snapshot.intentRevision(), params,
                    firstClear == io.tapstate.spi.store.PipelineIntentStore.FirstClearResult.CLEARED
                            || row != null && MongoPipelinePreparationFacts.completedStopClear(row, preparation, snapshot),
                    firstClear == io.tapstate.spi.store.PipelineIntentStore.FirstClearResult.UNPROVEN,
                    sameGeneration && snapshot.startAdmission() != null ? snapshot.startAdmission().refusal() : null);
        } catch (TapstateException malformed) {
            if (malformed.code() != IoError.DOCUMENT_UNREADABLE) throw malformed;
            return new PipelineDisplayHeader(mapping, preparation, Optional.empty(), Optional.of(malformed), recovering);
        }
    }

    /** Combined CONFIG snapshot for native deletion checks to avoid opening separate read transactions. */
    public record PipelineDeletionSnapshot(
            PipelineStateMapping mapping,
            PipelinePreparation preparation,
            Optional<PipelineIntentSnapshot> intent,
            Optional<io.tapstate.core.model.Resource> artifact,
            Optional<io.tapstate.spi.store.PipelineRetirementRequest> retiringRequest) {
        public PipelineDeletionSnapshot(
                PipelineStateMapping mapping,
                PipelinePreparation preparation,
                Optional<PipelineIntentSnapshot> intent,
                Optional<io.tapstate.core.model.Resource> artifact) {
            this(mapping, preparation, intent, artifact, Optional.empty());
        }
    }

    public PipelineDeletionSnapshot pipelineDeletionSnapshot(String pipelineId, boolean includeArtifact) {
        Objects.requireNonNull(pipelineId, "pipelineId");
        requireOpen();
        return StoreIo.call(() -> {
            var options = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
                    .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
            try (var session = connection.client().startSession()) {
                return session.withTransaction(() -> {
                    requireOpen();
                    var db = connection.database();
                    var pipelineRow = SystemCollections.PIPELINES.on(db).find(session, new Document("_id", pipelineId)).first();
                    var mappingRow = SystemCollections.OPERATOR_GENERATIONS.on(db).find(session, new Document("_id", pipelineId)).first();
                    if (pipelineRow == null && mappingRow == null) return null;
                    var mapping = MongoPipelineStateMappings.decode(pipelineId, mappingRow);
                    if ((mapping.phase() == PipelineStateMapping.Phase.RETIRED) != (pipelineRow == null)) {
                        throw MongoPipelinePreparationFacts.unreadable(pipelineId);
                    }
                    var preparation = MongoPipelinePreparationFacts.decode(pipelineId, mappingRow, clusterId);
                    var intentStore = new MongoPipelineIntentStore(connection.client(), db, clusterId, bindings);
                    var intent = intentStore.loadForSnapshotInTransaction(session, pipelineId);
                    var artifact = includeArtifact
                            ? artifacts.getPipelineInTransaction(session, pipelineId, pipelineRow)
                            : Optional.<io.tapstate.core.model.Resource>empty();
                    var retiringRequest = mapping.phase() == PipelineStateMapping.Phase.RETIRING && mappingRow != null
                            ? Optional.of(MongoPipelineRetirementFacts.read(mappingRow).request())
                            : Optional.<io.tapstate.spi.store.PipelineRetirementRequest>empty();
                    return new PipelineDeletionSnapshot(mapping, preparation, intent, artifact, retiringRequest);
                }, options);
            }
        });
    }

    public PipelineStateMappings pipelineStates() {
        return pipelineStates;
    }

    public java.util.Optional<io.tapstate.spi.store.PipelineStateMapping> pipelineState(String pipelineId, java.time.Duration budget) {
        requireOpen();
        return ((MongoPipelineStateMappings) pipelineStates).read(pipelineId,new MongoReadBudget(budget));
    }

    public io.tapstate.spi.store.PipelineRetirements retirements() {
        requireOpen();return new MongoPipelineRetirements(connection.client(),connection.database(),clusterId,bindings,artifacts,
                (MongoRequiredNoteStore)requiredNotes,this::requireOpen);
    }
    public void requireRetiredPipelinePredecessor(io.tapstate.spi.store.PipelineIntentScope current, io.tapstate.spi.store.PipelineIntentScope earlier) {
        requireOpen(); new MongoPipelineStatePreparations(connection.client(),connection.database(),clusterId,bindings,artifacts,this::requireOpen)
                .requireRetiredPredecessor(current,earlier);
    }

    public Optional<io.tapstate.spi.store.SourceBindingSnapshot> retainedCaptureSourceBinding(String sourceId) {
        requireOpen();
        var result = artifacts.retainedCaptureSourceBinding(sourceId);
        requireOpen();
        return result;
    }

    public Optional<io.tapstate.spi.store.SourceBindingSnapshot> sourceBindingForSinkStartup(String sourceId) {
        requireOpen();
        var result = artifacts.sourceBindingForSinkStartup(sourceId);
        requireOpen();
        return result;
    }

    public void requireCompletedStopPurge(io.tapstate.spi.store.PipelineIntentSnapshot purge,
            String operation, io.tapstate.spi.store.WorkloadClaimFence node) {
        ((MongoPipelineStateRebuilds) rebuilds()).requireCompletedStopPurge(purge, operation, node);
    }

    public io.tapstate.spi.store.CaptureStatePreparations capturePreparations() {
        requireOpen();return new MongoCaptureStatePreparations(connection.client(),connection.database(),clusterId,bindings,artifacts,this::requireOpen);
    }

    public io.tapstate.spi.store.PipelineStatePreparations preparations() {
        requireOpen();
        return new MongoPipelineStatePreparations(connection.client(), connection.database(), clusterId, bindings, artifacts, this::requireOpen);
    }
    /** A native, load-only proof for model copies before this exact physical generation is prepared. */
    public AuthoringModels authoringModels(io.tapstate.spi.store.PipelineIntentScope scope) {
        requireOpen();
        var previous = ((MongoPipelineStatePreparations) preparations()).authoringPredecessor(scope);
        var recovery=cacheRecoveries().read(scope.pipelineId());
        if(recovery.isPresent() && !recovery.orElseThrow().targetScope().equals(scope))throw MongoCachePipelineAccess.fenced();
        return new AuthoringModels(this, scope, previous,recovery);
    }

    public AuthoringModels publicationAuthoringModels(io.tapstate.spi.store.PipelineIntentScope scope) {
        requireOpen();
        var facts = ((MongoPipelineStatePreparations) preparations()).authoringFacts(scope);
        return new AuthoringModels(this, scope, facts.predecessor(), facts.recovery());
    }
    public static final class AuthoringModels {
        private final MongoConfigurationDomain owner;
        private final io.tapstate.spi.store.PipelineIntentScope scope;
        private final java.util.Optional<io.tapstate.spi.store.PipelineRetirementResult> predecessor;
        private final java.util.Optional<io.tapstate.spi.store.PipelineCacheRecovery> recovery;
        private AuthoringModels(MongoConfigurationDomain owner, io.tapstate.spi.store.PipelineIntentScope scope,
                java.util.Optional<io.tapstate.spi.store.PipelineRetirementResult> predecessor,
                java.util.Optional<io.tapstate.spi.store.PipelineCacheRecovery> recovery) {
            this.owner = owner; this.scope = scope; this.predecessor = predecessor;this.recovery=recovery;
        }
        public io.tapstate.spi.store.PipelineIntentScope scope() { return scope; }
        java.util.Optional<io.tapstate.spi.store.PipelineRetirementResult> predecessor() { return predecessor; }
        java.util.Optional<io.tapstate.spi.store.PipelineCacheRecovery> recovery() {return recovery;}
        void requireActive() {
            owner.requireOpen();
            if (!predecessor.equals(((MongoPipelineStatePreparations) owner.preparations()).authoringPredecessor(scope))
                    || !recovery.equals(owner.cacheRecoveries().read(scope.pipelineId())))
                throw MongoCachePipelineAccess.fenced();
        }
        void requirePublicationActive() {
            owner.requireOpen();
            var current = ((MongoPipelineStatePreparations) owner.preparations()).authoringFacts(scope);
            if (!predecessor.equals(current.predecessor()) || !recovery.equals(current.recovery()))
                throw MongoCachePipelineAccess.fenced();
        }
        @Override public String toString() { return "AuthoringModels[original]"; }
    }

    /** A discovery hint must not get ahead of the majority snapshot used for task definitions. */
    public long validationDiscoveryRevision() {
        requireOpen();
        return StoreIo.call(() -> {
            try (var session = connection.client().startSession()) {
                return session.withTransaction(() -> {
                    requireOpen();
                    return ConfigurationVersion.read(session, SystemCollections.CONFIGURATION_VERSION.on(connection.database()));
                }, TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
                        .writeConcern(WriteConcern.MAJORITY.withJournal(true)).readPreference(ReadPreference.primary()).build());
            }
        });
    }

    /** Display facts share the full binding audit and its original CONFIG snapshot. */
    public record StorageStatusRead(io.tapstate.spi.store.StorageSetupStateStore.View setup,
            Optional<io.tapstate.spi.store.StorageRecoveryCommands.Plan> recovery,
            long configurationRevision, Optional<io.tapstate.core.model.SourceResource> defaultSource) {
        @Override public String toString() { return "StorageStatusRead[redacted]"; }
    }

    public StorageStatusRead storageStatusRead(boolean businessAdmitted) {
        requireOpen();
        return MongoStructureFailureScope.call(connection.client(), null, () -> StoreIo.call(() -> {
            try (var session = connection.client().startSession()) {
                return session.withTransaction(() -> {
                    requireOpen();
                    var status = bindings.readStatusForStorageLifecycle(session);
                    var facts = status.facts();
                    var setup = storageSetupStateStore().view(facts);
                    var preparation = setup.cachePreparation();
                    boolean completedCloudSetup = setup.status().phase() == StorageSetupStateStore.Phase.COMPLETE
                            && preparation.filter(value -> value.authScope().mode() == StorageBinding.Mode.CLOUD).isPresent();
                    boolean recoveryAvailable = businessAdmitted
                            || preparation.map(value -> value.authScope().authGeneration() > 1).orElse(false)
                            || facts.loaded().filter(loaded -> {
                                var recovery = loaded.recovery().row();
                                return recovery.containsKey(MongoClusterHistoryResetControl.FIELD)
                                        || completedCloudSetup && recovery.containsKey("pendingRecovery");
                            }).isPresent();
                    var commands = new MongoStorageRecoveryCommands(connection.client(), connection.database(), bindings, artifacts, this::requireOpen);
                    var recovery = recoveryAvailable
                            ? commands.current(session, preparation.orElseThrow().authScope(), facts)
                            : Optional.<io.tapstate.spi.store.StorageRecoveryCommands.Plan>empty();
                    long revision = status.revision();
                    requireOpen();
                    return new StorageStatusRead(setup, recovery, revision, facts.loaded().map(MongoStorageBindingStore.Loaded::defaultSource));
                }, TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
                        .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build());
            }
        }));
    }

    public long configurationRevision() {
        requireOpen();
        return StoreIo.call(() -> {
            try (var session = connection.client().startSession()) {
                return session.withTransaction(() -> {
                    requireOpen();
                    return ConfigurationVersion.read(session, SystemCollections.CONFIGURATION_VERSION.on(connection.database()));
                });
            }
        });
    }

    /** The deployment has shut down and isolated legacy writers before this business startup. */
    public void prepareClusterRecoveryStorage(CachePreparation original, MongoCacheDomain cache, Runnable local) {
        prepareClusterRecoveryStorage(original, cache, local, false);
    }

    /** Ordinary startup can defer a retained rate-history TTL mismatch to history access. */
    public void openClusterRecoveryStorage(CachePreparation original, MongoCacheDomain cache, Runnable local) {
        prepareClusterRecoveryStorage(original, cache, local, true);
    }

    private void prepareClusterRecoveryStorage(CachePreparation original, MongoCacheDomain cache, Runnable local,
            boolean ordinaryStartup) {
        requireOpen(); local.run();
        var binding = bindings.load().orElseThrow(MongoCacheIdentity::fenced);
        bindings.requireAuthenticationPublished(original);
        cache.requireRecoveryTarget(binding);
        var database = connection.database();
        var schema = StoreIo.call(() -> durable(SystemCollections.SCHEMA_MIGRATIONS.on(database))
                .find(new Document("_id", "config")).first());
        String validationOperation = MongoValidationSchema.configurationDeclaresValidation(schema)
                ? MongoValidationSchema.readyConfiguration(schema).getString("operationId") : null;
        boolean published = cache.prepareLegacyClusterRecoveryInputs(original, validationOperation, local);
        cache.prepareClusterRecoveryStorage(original, local, ordinaryStartup && published, cursor -> StoreIo.call(() -> {
            try (var session = connection.client().startSession()) {
                return session.withTransaction(() -> {
                    local.run();
                    if (!bindings.cachePreparationForTransaction(session).filter(original::equals).isPresent())
                        throw MongoCacheIdentity.fenced();
                    var configRevision = ConfigurationVersion.read(session, SystemCollections.CONFIGURATION_VERSION.on(database));
                    var actualSchema = SystemCollections.SCHEMA_MIGRATIONS.on(database)
                            .find(session, new Document("_id", "config")).first();
                    if (!schema.equals(actualSchema)) throw MongoCacheIdentity.fenced();
                    var filter = cursor == null ? new Document() : new Document("_id", new Document("$gt", cursor));
                    var ids = SystemCollections.PIPELINES.on(database).find(session, filter)
                            .sort(new Document("_id", 1)).projection(new Document("_id", 1))
                            .limit(MongoCacheClusterRecoveryPreparation.BATCH_SIZE).into(new java.util.ArrayList<>());
                    var mappings = SystemCollections.OPERATOR_GENERATIONS.on(database);
                    var prepared = new java.util.ArrayList<io.tapstate.spi.store.PipelinePreparation>(ids.size());
                    boolean lifecyclePending = false;
                    for (var id : ids) {
                        if (!(id.get("_id") instanceof String pipeline) || pipeline.isBlank())
                            throw MongoCacheClusterRecoveryPreparation.unreadable("pipelineId");
                        var mapping = mappings.find(session, id).first();
                        var identity = MongoPipelineStateMappings.decode(pipeline, mapping);
                        if (identity.phase() == io.tapstate.spi.store.PipelineStateMapping.Phase.ACTIVE) {
                            prepared.add(MongoPipelinePreparationFacts.decode(pipeline, mapping, clusterId));
                        } else {
                            lifecyclePending = true;
                            prepared.add(new io.tapstate.spi.store.PipelinePreparation(pipeline, identity.stateGeneration(),
                                    io.tapstate.spi.store.PipelinePreparation.Phase.UNASSIGNED, null, null, null));
                        }
                    }
                    return new MongoCacheClusterRecoveryPreparation.Page(configRevision, java.util.List.copyOf(prepared), lifecyclePending);
                }, TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
                        .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build());
            }
        }));
    }

    public io.tapstate.spi.store.StorageRecoveryCommands recoveryCommands() {
        requireOpen();
        return recoveryControl(this::requireOpen);
    }

    private MongoStorageRecoveryCommands recoveryControl(Runnable active) {
        return new MongoStorageRecoveryCommands(connection.client(), connection.database(), bindings, artifacts, active);
    }

    /** The original authored inventory and exact CACHE layout are sampled by their respective clients. */
    public StorageRecoveryCommands.Manifest inspectClusterHistoryReset(CachePreparation original, MongoCacheDomain cache,
            StorageRecoveryCommands.Selection selection, Runnable active) {
        if (selection.extent() != StorageRecoveryCommands.Extent.CLUSTER_HISTORY_RESET) throw MongoCacheIdentity.fenced();
        requireOpen(); active.run();
        bindings.requireAuthenticationPublished(original);
        var binding = bindings.load().orElseThrow(MongoCacheIdentity::fenced);
        cache.requireRecoveryTarget(binding);
        long revision = configurationRevision();
        var pipelines = historyResetPipelines(original.authScope(), revision);
        var affected = pipelines.stream().map(PipelinePreparation::pipelineId).collect(java.util.stream.Collectors.toSet());
        var definitions = historyResetDefinitions(affected, io.tapstate.spi.store.StorageBinding.defaultSourceId(binding.mode()));
        var inventory = cache.inspectClusterHistoryReset(original, pipelines, active);
        if (configurationRevision() != revision) throw MongoCacheIdentity.fenced();
        active.run();
        return new StorageRecoveryCommands.Manifest(selection, affected, definitions, inventory.fingerprint(), revision, null, inventory);
    }

    private Map<String, String> historyResetDefinitions(java.util.Set<String> pipelines, String defaultSource) {
        var resources = new java.util.HashMap<String, io.tapstate.core.model.Resource>();
        for (var resource : artifacts.list()) resources.put(resource.id(), resource);
        var frontier = new java.util.ArrayDeque<String>(pipelines);
        frontier.add(defaultSource);
        var definitions = new java.util.TreeMap<String, String>();
        while (!frontier.isEmpty()) {
            String id = frontier.removeFirst();
            if (definitions.containsKey(id)) continue;
            var resource = resources.get(id);
            if (resource == null) throw MongoCacheIdentity.fenced();
            definitions.put(id, io.tapstate.core.model.canonical.CanonicalHash.of(resource));
            for (var edge : io.tapstate.core.dsl.ReferenceGraph.declaredReferences(resource)) frontier.add(edge.id());
        }
        return definitions;
    }

    private List<PipelinePreparation> historyResetPipelines(CacheAuthScope original, Long revision) {
        var database = connection.database();
        return StoreIo.call(() -> {
            try (var session = connection.client().startSession()) {
                return session.withTransaction(() -> {
                    requireOpen();
                    if (!bindings.cachePreparationForTransaction(session).map(CachePreparation::authScope).filter(original::equals).isPresent()
                            || revision != null && revision != ConfigurationVersion.read(session, SystemCollections.CONFIGURATION_VERSION.on(database)))
                        throw MongoCacheIdentity.fenced();
                    var pipelines = new java.util.ArrayList<PipelinePreparation>();
                    var mappings = SystemCollections.OPERATOR_GENERATIONS.on(database);
                    try (var cursor = SystemCollections.PIPELINES.on(database).find(session).projection(new Document("_id", 1))
                            .sort(new Document("_id", 1)).batchSize(MongoCacheClusterRecoveryPreparation.BATCH_SIZE).iterator()) {
                        while (cursor.hasNext()) {
                            var keys = new java.util.ArrayList<String>();
                            while (keys.size() < MongoCacheClusterRecoveryPreparation.BATCH_SIZE && cursor.hasNext()) {
                                if (!(cursor.next().get("_id") instanceof String id) || id.isBlank()) throw MongoCacheIdentity.fenced();
                                keys.add(id);
                            }
                            var rows = new java.util.HashMap<String, Document>();
                            mappings.find(session, new Document("_id", new Document("$in", keys)))
                                    .forEach(row -> rows.put(row.getString("_id"), row));
                            for (String id : keys) {
                                var row = rows.get(id);
                                if (MongoPipelineStateMappings.decode(id, row).phase() != PipelineStateMapping.Phase.ACTIVE)
                                    throw MongoCacheIdentity.fenced();
                                var preparation = MongoPipelinePreparationFacts.decode(id, row, clusterId);
                                if (preparation.scope() != null && !preparation.scope().equals(new io.tapstate.spi.store.PipelineIntentScope(
                                        original.clusterId(), original.bindingVersion(), original.cacheIncarnation(), id, preparation.stateGeneration())))
                                    throw MongoCacheIdentity.fenced();
                                pipelines.add(preparation);
                            }
                        }
                    }
                    return List.copyOf(pipelines);
                }, TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
                        .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build());
            }
        });
    }

    /** A confirmed operation can continue from its own control record before authentication is available. */
    public Optional<StorageRecoveryCommands.Plan> pendingClusterHistoryReset() {
        if (setupStates().load().phase() != io.tapstate.spi.store.StorageSetupStateStore.Phase.COMPLETE) return Optional.empty();
        return bindings.cachePreparation().flatMap(current -> recoveryControl(this::requireOpen).historyReset(current.authScope()))
                .map(MongoClusterHistoryResetControl.State::plan)
                .filter(plan -> plan.phase() == StorageRecoveryCommands.Phase.CONFIRMED || plan.phase() == StorageRecoveryCommands.Phase.RUNNING);
    }

    public void verifyStoppedRecoveryPreflight(CachePreparation current, MongoCacheDomain cache, Runnable local) {
        var reset = recoveryControl(local).historyReset(current.authScope())
                .filter(state -> state.step() == MongoClusterHistoryResetControl.Step.COMPLETE && current.equals(state.target()));
        if (reset.isEmpty()) {
            cache.verifyAuthenticationOnly(current.authScope());
            return;
        }
        var plan = reset.orElseThrow().plan();
        if (!cache.hasHistoryResetReplacement(current, plan.operationId(), plan.manifest().historyReset(), local))
            throw MongoCacheIdentity.fenced();
    }

    public void continueClusterHistoryReset(StorageRecoveryCommands.Plan requested, MongoCacheDomain cache, Runnable local) {
        var control = recoveryControl(() -> { requireOpen(); local.run(); });
        var current = bindings.cachePreparation().orElseThrow(MongoCacheIdentity::fenced);
        cache.requireRecoveryTarget(bindings.load().orElseThrow(MongoCacheIdentity::fenced));
        var reset = control.historyReset(current.authScope(), requested.operationId()).orElseThrow(MongoCacheIdentity::fenced);
        var original = reset.original();
        var plan = reset.plan();
        if (!plan.planHash().equals(requested.planHash()) || !plan.originalScope().equals(requested.originalScope()))
            throw MongoCacheIdentity.fenced();
        var inventory = plan.manifest().historyReset();
        while (reset.step() != MongoClusterHistoryResetControl.Step.COMPLETE) {
            local.run();
            reset = switch (reset.step()) {
                case CONFIRMED -> control.recordHistoryResetRetired(reset,
                        cache.retireClusterHistoryReset(original, plan.operationId(), inventory,
                                historyResetPipelines(original.authScope(), null), local));
                case RETIRED -> control.recordHistoryResetSeal(reset,
                        cache.sealClusterHistoryReset(original, plan.operationId(), inventory, local));
                case PAYLOAD_SEALED -> control.allocateHistoryResetAuth(reset);
                case AUTH_ALLOCATED -> control.completeHistoryReset(reset, cache.replaceClusterHistoryReset(original, reset.target(),
                        plan.operationId(), inventory, reset.sealedRevision(), local));
                default -> throw MongoCacheIdentity.fenced();
            };
        }
    }
    public io.tapstate.spi.store.SharedSrsRecoveryPreparations sharedRecoveryPreparations() {
        requireOpen();return new MongoStorageRecoveryCommands(connection.client(),connection.database(),bindings,artifacts,this::requireOpen);
    }
    public io.tapstate.spi.store.CacheRecoveryStore cacheRecoveries() {
        requireOpen();
        return new MongoCacheRecoveryStore(connection.client(), connection.database(), bindings, artifacts, clusterId, this::requireOpen);
    }

    public void requireOriginalInitialPreparation(io.tapstate.spi.store.CachePreparation original) {
        requireOpen(); bindings.requireOriginalInitialPreparation(original);
    }

    public io.tapstate.core.model.SourceResource initialOpRecoverySource(io.tapstate.spi.store.CacheAuthScope scope, boolean allowCompleted) {
        requireOpen();
        return StoreIo.call(() -> {
            try (var session = connection.client().startSession()) {
                return session.withTransaction(() -> MongoInitialOpRecovery.require(connection.client(), session,
                        connection.database(), bindings, artifacts, scope, allowCompleted));
            }
        });
    }

    /** An unforgeable committed winner, not a DTO that a caller can reconstruct from RUNNING. */
    public static final class InitialOpRecovery {
        private final MongoConfigurationDomain owner;
        private final io.tapstate.spi.store.StorageRecoveryCommands.Plan plan;
        private final boolean first;
        private final java.util.concurrent.atomic.AtomicBoolean attempted = new java.util.concurrent.atomic.AtomicBoolean();
        private InitialOpRecovery(MongoConfigurationDomain owner, io.tapstate.spi.store.StorageRecoveryCommands.Plan plan, boolean first) {
            this.owner = owner; this.plan = plan; this.first = first;
        }
        public io.tapstate.spi.store.StorageRecoveryCommands.Plan plan() { return plan; }
        boolean mayCreate() { return first && !attempted.get(); }
        @Override public String toString() { return "InitialOpRecovery[owned]"; }
    }

    public InitialOpRecovery startInitialOpRecovery(io.tapstate.spi.store.StorageRecoveryCommands.Plan original, Runnable active) {
        requireOpen(); active.run();
        var commands = new MongoStorageRecoveryCommands(connection.client(), connection.database(), bindings, artifacts,
                () -> { requireOpen(); active.run(); });
        var result = commands.startInitialOp(original);
        // A transaction retry carries its own result. Only the confirmed committed callback wins.
        return new InitialOpRecovery(this, result.plan(), result.won());
    }

    public void prepareInitialOpRecovery(MongoCacheDomain cache, InitialOpRecovery invocation, Runnable active) {
        requireOpen();
        if (invocation == null || invocation.owner != this) throw MongoCachePipelineAccess.fenced();
        var running = invocation.plan;
        Runnable original = () -> requireInitialOpOperation(running, active);
        original.run(); cache.requireRecoveryTarget(bindings.load().orElseThrow(MongoCachePipelineAccess::fenced));
        var preparation = new io.tapstate.spi.store.CachePreparation(running.operationId(), running.originalScope());
        Runnable local = () -> { requireOpen(); active.run(); };
        if (running.phase() == io.tapstate.spi.store.StorageRecoveryCommands.Phase.RUNNING) {
            if (invocation.first && invocation.attempted.compareAndSet(false, true)) cache.prepareAuth(preparation.authScope(), preparation.operationId(), local);
            else cache.resumeInitialAuth(preparation, local);
            original.run(); cache.resumeValidationSchema(preparation, running.operationId());
            cache.prepareConfirmedInitialBusiness(preparation, local); original.run();
            boolean enabled = StoreIo.call(() -> { try (var session = connection.client().startSession()) {
                return session.withTransaction(() -> {
                    requireInitialOpOperation(session, running);
                    return MongoValidationPreparations.validationEnabled(session, connection.database(), clusterId);
                });
            } });
            if (enabled) {
                cache.prepareValidationSchema(preparation, running.operationId()); original.run();
                publishInitialOpValidationSchema(running, local);
            } else {
                try (var schema = ValidationSchemaPreparation.open(connection.configurationSettings(), clusterId, java.util.UUID.fromString(running.operationId()),
                        true, preparation, local, running)) {
                    schema.prepareInitial(cache);
                }
            }
        } else if (running.phase() == io.tapstate.spi.store.StorageRecoveryCommands.Phase.COMPLETE) {
            cache.verifyInitialRecovery(preparation);
            var receipt = initialOpValidationReceipt(running);
            if (receipt != null) {
                MongoValidationSchema.requireReady(connection.database(), true);
                cache.verifyValidationReady(preparation, receipt.operationId());
            }
            if (!Objects.equals(receipt, initialOpValidationReceipt(running))) throw MongoCachePipelineAccess.fenced();
        } else throw MongoCachePipelineAccess.fenced();
        original.run();
    }

    private void requireInitialOpOperation(io.tapstate.spi.store.StorageRecoveryCommands.Plan original, Runnable active) {
        requireOpen(); active.run();
        if (original.phase() != io.tapstate.spi.store.StorageRecoveryCommands.Phase.RUNNING
                && original.phase() != io.tapstate.spi.store.StorageRecoveryCommands.Phase.COMPLETE) throw MongoCachePipelineAccess.fenced();
        StoreIo.run(() -> {
            try (var session = connection.client().startSession()) {
                session.withTransaction(() -> {
                    requireInitialOpOperation(session, original);
                    return null;
                });
            }
        });
        requireOpen(); active.run();
    }

    /** Reads the original initial-only closure without preparing or starting any CACHE work. */
    public io.tapstate.core.model.SourceResource initialCloudRecoverySource(io.tapstate.spi.store.CacheAuthScope scope) {
        requireOpen();
        return StoreIo.call(() -> {
            try (var session = connection.client().startSession()) {
                return session.withTransaction(() -> {
                    requireOpen();
                    return MongoInitialCloudRecovery.require(session, connection.database(), bindings, artifacts, scope);
                });
            }
        });
    }

    private void requireInitialOpOperation(com.mongodb.client.ClientSession session, io.tapstate.spi.store.StorageRecoveryCommands.Plan original) {
        var row = SystemCollections.STORAGE_RECOVERY.on(connection.database()).find(session, new Document("_id", CLUSTER_ROW_ID)).first();
        if (row == null || MongoStorageRecoveryCommands.pending(row).filter(original::equals).isEmpty()) throw MongoCachePipelineAccess.fenced();
        MongoInitialOpRecovery.requireManifest(connection.client(), session, connection.database(), bindings, artifacts,
                original.originalScope(), original.manifest(), true);
    }

    private ValidationSchemaStatus initialOpValidationReceipt(io.tapstate.spi.store.StorageRecoveryCommands.Plan original) {
        return StoreIo.call(() -> { try (var session = connection.client().startSession()) {
            return session.withTransaction(() -> {
                requireInitialOpOperation(session, original);
                var row = SystemCollections.SCHEMA_MIGRATIONS.on(connection.database()).find(session, new Document("_id", "config")).first();
                if (!MongoValidationSchema.configurationHasValidation(connection.database(), row)) return null;
                var marker = MongoValidationSchema.requireConfiguration(row, "READY");
                var scope = new io.tapstate.spi.store.CacheBusinessScope(clusterId, original.originalScope().bindingVersion(), original.originalScope().cacheIncarnation());
                if (!scope.equals(MongoValidationSchema.scope(marker)) || marker.getLong("initializedPipelines") != 0) throw MongoValidationSchema.refused();
                return new ValidationSchemaStatus(marker.getString("operationId"), true, 0);
            });
        } });
    }

    private void publishInitialOpValidationSchema(io.tapstate.spi.store.StorageRecoveryCommands.Plan original, Runnable local) {
        StoreIo.run(() -> { try (var session = connection.client().startSession()) {
            session.withTransaction(() -> {
                requireOpen(); local.run(); requireInitialOpOperation(session, original);
                var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(connection.database());
                var previous = schemas.find(session, new Document("_id", "config")).first();
                var marker = MongoValidationSchema.requireConfiguration(previous, "READY");
                var scope = new io.tapstate.spi.store.CacheBusinessScope(clusterId, original.originalScope().bindingVersion(), original.originalScope().cacheIncarnation());
                if (!scope.equals(MongoValidationSchema.scope(marker)) || marker.getLong("initializedPipelines") != 0) throw MongoValidationSchema.refused();
                if (!original.operationId().equals(marker.get("operationId"))) {
                    ConfigurationVersion.advance(session, SystemCollections.CONFIGURATION_VERSION.on(connection.database()), connection.client());
                    if (schemas.updateOne(session, previous, new Document("$set", new Document("validation",
                            MongoValidationSchema.recoveredMarker(marker, original.operationId(), 0, scope)))).getMatchedCount() != 1) throw MongoValidationSchema.refused();
                }
                requireOpen(); local.run(); return null;
            });
        } });
    }

    /** Prepares only the business domain after atomic all-stopped publication and caller-proven old-writer isolation. */
    public void prepareStoppedRecovery(MongoCacheDomain cache, io.tapstate.spi.store.StorageRecoveryCommands.Plan running,
            Runnable localIsolationGuard) {
        requireOpen();localIsolationGuard.run();
        var recoveries=(MongoCacheRecoveryStore)cacheRecoveries();
        recoveries.requireStopped(running);
        boolean validation = StoreIo.call(() -> {
            try (var session = connection.client().startSession()) {
                return session.withTransaction(() -> {
                    requireOpen(); localIsolationGuard.run(); recoveries.requireStopped(session, running);
                    return MongoValidationPreparations.validationEnabled(session, connection.database(), clusterId);
                });
            }
        });
        if (validation) {
            long started = System.nanoTime();
            while (!recoveries.closeValidationReports(running, 20)) {
                requireOpen(); localIsolationGuard.run();
                if (System.nanoTime() - started >= java.time.Duration.ofSeconds(30).toNanos()) throw MongoValidationSchema.refused();
            }
        }
        cache.requireRecoveryTarget(bindings.load().orElseThrow(MongoCachePipelineAccess::fenced));
        var newBusiness = new CachePreparation(running.operationId(), running.originalScope());
        Runnable local = () -> { requireOpen(); localIsolationGuard.run(); };
        var reset = running.previousOperationId() == null ? Optional.<MongoClusterHistoryResetControl.State>empty()
                : recoveryControl(local).historyReset(running.originalScope(), running.previousOperationId())
                        .filter(state -> state.step() == MongoClusterHistoryResetControl.Step.COMPLETE
                                && state.target().authScope().equals(running.originalScope()));
        // CONFIG validation stays outside CACHE transactions; their callbacks only check this local lifecycle.
        if (reset.isPresent()) {
            var receipt = reset.orElseThrow();
            cache.prepareClusterHistoryResetBusiness(newBusiness, receipt.plan().operationId(), receipt.plan().manifest().historyReset(),
                    running.controlRevision(), validation ? running.operationId() : null, local);
        } else {
            if (validation) cache.resumeValidationSchema(newBusiness, running.operationId());
            cache.prepareConfirmedInitialBusiness(newBusiness, local);
            if (validation) cache.prepareValidationSchema(newBusiness, running.operationId());
        }
        if (validation) {
            recoveries.requireStopped(running); localIsolationGuard.run();
            publishValidationRecoverySchema(running, localIsolationGuard, session -> recoveries.requireStopped(session, running));
        }
        recoveries.requireStopped(running);localIsolationGuard.run();requireOpen();
    }

    /** Only the exact current confirmed runtime operation can authorize an initial business birth. */
    public void prepareInitialCloudRecovery(MongoCacheDomain cache, io.tapstate.spi.store.StorageRecoveryCommands.Plan running,
            Runnable requireActive) {
        Runnable original = () -> {
            requireOpen(); requireActive.run();
            StoreIo.run(() -> {
                try (var session = connection.client().startSession()) {
                    session.withTransaction(() -> {
                        requireInitialCloudRecovery(session, running);
                        return null;
                    });
                }
            });
        };
        original.run(); cache.requireRecoveryTarget(bindings.load().orElseThrow(MongoCachePipelineAccess::fenced));
        boolean validation = StoreIo.call(() -> {
            try (var session = connection.client().startSession()) {
                return session.withTransaction(() -> {
                    requireOpen(); requireActive.run(); requireInitialCloudRecovery(session, running);
                    boolean enabled = MongoValidationPreparations.validationEnabled(session, connection.database(), clusterId);
                    if (enabled && SystemCollections.VALIDATION_TASKS.on(connection.database()).find(session,
                            MongoValidationPreparations.unfinishedReports(clusterId, null)).limit(1).first() != null) throw MongoValidationSchema.refused();
                    return enabled;
                });
            }
        });
        if (validation) cache.resumeValidationSchema(new io.tapstate.spi.store.CachePreparation(running.operationId(), running.originalScope()), running.operationId());
        cache.prepareConfirmedInitialBusiness(new io.tapstate.spi.store.CachePreparation(running.operationId(), running.originalScope()), original);
        if (validation) {
            cache.prepareValidationSchema(new io.tapstate.spi.store.CachePreparation(running.operationId(), running.originalScope()), running.operationId());
            original.run();
            publishValidationRecoverySchema(running, requireActive, session -> requireInitialCloudRecovery(session, running));
        }
        original.run();
    }

    private void requireInitialCloudRecovery(com.mongodb.client.ClientSession session, io.tapstate.spi.store.StorageRecoveryCommands.Plan running) {
        var root = SystemCollections.STORAGE_RECOVERY.on(connection.database()).find(session, new Document("_id", CLUSTER_ROW_ID)).first();
        if (root == null || !MongoStorageRecoveryCommands.pending(root).filter(running::equals).isPresent()
                || running.phase() != io.tapstate.spi.store.StorageRecoveryCommands.Phase.RUNNING) throw MongoCachePipelineAccess.fenced();
        MongoInitialCloudRecovery.requireManifest(session, connection.database(), bindings, artifacts, running.originalScope(), running.manifest());
    }

    private void publishValidationRecoverySchema(io.tapstate.spi.store.StorageRecoveryCommands.Plan running, Runnable local,
            java.util.function.Consumer<com.mongodb.client.ClientSession> requireOriginal) {
        StoreIo.run(() -> {
            try (var session = connection.client().startSession()) {
                session.withTransaction(() -> {
                    requireOpen(); local.run(); requireOriginal.accept(session);
                    if (running.manifest().affectedPipelineIds().isEmpty() && SystemCollections.VALIDATION_TASKS.on(connection.database()).find(session,
                            MongoValidationPreparations.unfinishedReports(clusterId, null)).limit(1).first() != null) throw MongoValidationSchema.refused();
                    for (String pipeline : running.manifest().affectedPipelineIds()) {
                        MongoValidationPreparations.requireCacheReplacement(session, connection.database(), clusterId, pipeline, running);
                        MongoValidationAdmissionStore.requireClosedPipelinePermissions(session, connection.database(), clusterId, pipeline);
                    }
                    var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(connection.database());
                    var original = schemas.find(session, new Document("_id", "config")).first();
                    var marker = MongoValidationSchema.requireConfiguration(original, "READY");
                    var scope = new io.tapstate.spi.store.CacheBusinessScope(clusterId, running.originalScope().bindingVersion(), running.originalScope().cacheIncarnation());
                    if (scope.equals(MongoValidationSchema.scope(marker)) && !running.operationId().equals(marker.get("operationId"))) throw MongoValidationSchema.refused();
                    if (schemas.updateOne(session, original, new Document("$set", new Document("validation",
                            MongoValidationSchema.recoveredMarker(marker, running.operationId(), marker.getLong("initializedPipelines"), scope)))).getMatchedCount() != 1)
                        throw MongoValidationSchema.refused();
                    requireOpen(); local.run(); return null;
                });
            }
        });
    }
    /** Inspects the exact original endpoint without disturbing a still-owned business runtime. */
    public boolean authenticationRecoveryRequired(MongoCacheDomain candidate, Runnable active) {
        requireOpen(); Objects.requireNonNull(candidate); Objects.requireNonNull(active); active.run();
        var original = bindings.authenticationRecovery();
        candidate.requireRecoveryTarget(bindings.load().orElseThrow(MongoCachePipelineAccess::fenced));
        if (original.pending()) return true;
        if (candidate.emptyForAuthenticationRecovery()) {
            candidate.verifyRecoveryPermissions(); active.run(); return true;
        }
        candidate.verifyPublishedAuthenticationRecovery(original.preparation().authScope());
        bindings.requireAuthenticationPublished(original.preparation()); active.run(); return false;
    }

    /** Internal startup continuation only: this prepares no business structure and never changes the saved endpoint. */
    public io.tapstate.spi.store.CachePreparation prepareAuthenticationRecovery(MongoCacheDomain candidate, Runnable active) {
        requireOpen(); Objects.requireNonNull(candidate); Objects.requireNonNull(active);
        active.run();
        var original = bindings.authenticationRecovery();
        var bound = bindings.load().orElseThrow(MongoCachePipelineAccess::fenced);
        candidate.requireRecoveryTarget(bound);
        if (!original.pending() && candidate.emptyForAuthenticationRecovery()) {
            candidate.verifyRecoveryPermissions(); active.run();
            original = bindings.reserveAuthenticationRecovery(original.preparation());
        }
        if (!original.pending()) {
            candidate.verifyPublishedAuthenticationRecovery(original.preparation().authScope());
            bindings.requireAuthenticationPublished(original.preparation()); active.run(); return original.preparation();
        }
        var expected = original.preparation();
        Runnable pending = () -> { requireOpen(); active.run(); bindings.requireAuthenticationRecoveryPending(expected); };
        candidate.prepareRecoveryAuthentication(expected, pending);
        var published = bindings.publishAuthenticationRecovery(expected);
        candidate.loadAuthScope(published.authScope()); bindings.requireAuthenticationPublished(published); active.run();
        return published;
    }
    public void requireAuthenticationPublished(io.tapstate.spi.store.CachePreparation original) {
        requireOpen(); bindings.requireAuthenticationPublished(Objects.requireNonNull(original));
    }

    public void requireAuthenticationPublished(io.tapstate.spi.store.CachePreparation original, java.time.Duration budget) {
        requireOpen(); bindings.requireAuthenticationPublished(Objects.requireNonNull(original), budget);
    }
    public void requireAuthenticationPublished(io.tapstate.spi.store.CachePreparation original, MongoReadBudget budget) {
        requireOpen(); bindings.requireAuthenticationPublished(Objects.requireNonNull(original), Objects.requireNonNull(budget));
    }

    /** HTTP admission reads authentication authority without auditing business configuration. */
    public boolean requireRequestAuthenticationPublished(io.tapstate.spi.store.CachePreparation original, MongoReadBudget budget) {
        requireOpen();
        return bindings.requireRequestAuthenticationPublished(Objects.requireNonNull(original), Objects.requireNonNull(budget));
    }

    /** Retains the current setup generation from the request's existing authority snapshot. */
    public Optional<io.tapstate.spi.store.StorageSetupScope> requestAuthenticationSetup(
            io.tapstate.spi.store.CachePreparation original, MongoReadBudget budget) {
        requireOpen();
        return bindings.requestAuthenticationSetup(Objects.requireNonNull(original), Objects.requireNonNull(budget));
    }

    public io.tapstate.spi.store.StorageSetupStateStore setupStates() {
        return storageSetupStateStore();
    }

    public io.tapstate.spi.store.StorageSetupStateStore.View storageSetupView(MongoReadBudget budget) {
        return storageSetupStateStore().loadView(Objects.requireNonNull(budget));
    }

    private MongoStorageSetupStateStore storageSetupStateStore() {
        requireOpen();
        return new MongoStorageSetupStateStore(connection.client(), connection.database(), bindings, this::requireOpen);
    }

    public StorageBindingStore bindings() {
        return bindings;
    }

    public record ResumeSources(io.tapstate.spi.store.PipelinePreparationInputs inputs,
            Function<String, TapstateException> conflict, java.util.function.Consumer<Map<String, String>> verifyRetainedSelection) {}

    /** Check the admitted Sources in each CONFIG write attempt while preserving intent admission. */
    public boolean commitRetainedResume(io.tapstate.spi.store.PipelineIntentScope scope, long expected,
            io.tapstate.core.lifecycle.DesiredState desired, ResumeSources sources, boolean explicitStart,
            io.tapstate.spi.store.PipelineIntentStore.RunAnalytics analytics, Runnable active) {
        return pipelineIntentStore().commitRetainedResume(scope, expected, desired, sources, explicitStart, analytics, active);
    }

    public enum RetainedStart { SAVED, VERSION_CONFLICT, FALLBACK }

    public RetainedStart commitRetainedStart(io.tapstate.spi.store.PipelineIntentScope scope, long expected,
            io.tapstate.core.lifecycle.DesiredState desired, io.tapstate.spi.store.PipelinePreparationInputs inputs,
            Runnable active, Runnable verifyRetainedSources) {
        return commitRetainedStart(scope, expected, desired, inputs, active, verifyRetainedSources,
                io.tapstate.spi.store.PipelineIntentStore.RunAnalytics.NONE);
    }

    public RetainedStart commitRetainedStart(io.tapstate.spi.store.PipelineIntentScope scope, long expected,
            io.tapstate.core.lifecycle.DesiredState desired, io.tapstate.spi.store.PipelinePreparationInputs inputs,
            Runnable active, Runnable verifyRetainedSources, io.tapstate.spi.store.PipelineIntentStore.RunAnalytics analytics) {
        requireOpen();
        if (MongoValidationClaimObservation.lacksSnapshotRead(connection.client())) return RetainedStart.FALLBACK;
        var store = new MongoPipelineIntentStore(connection.client(), connection.database(), clusterId, bindings);
        return store.guardedBy(() -> { requireOpen(); active.run(); })
                .commitRetainedStart(scope, expected, desired, inputs, artifacts, verifyRetainedSources, analytics);
    }

    public record ObservationCapture(String sourceId, String captureId) {
        public ObservationCapture {
            Objects.requireNonNull(sourceId, "sourceId");
            Objects.requireNonNull(captureId, "captureId");
        }
    }

    public record ObservationConfiguration(io.tapstate.core.model.PipelineResource pipeline,
            Map<String, io.tapstate.core.model.SourceResource> sources,
            Map<String, io.tapstate.spi.store.CapturePreparation> captures) {
        public ObservationConfiguration { sources = Map.copyOf(sources); captures = Map.copyOf(captures); }
    }

    public record ObservationCheck(boolean changed, Optional<ObservationConfiguration> configuration) {
        static ObservationCheck fallback() { return new ObservationCheck(false, Optional.empty()); }
        static ObservationCheck superseded() { return new ObservationCheck(true, Optional.empty()); }
    }

    private volatile boolean observationCollectionsInspected;

    public ObservationCheck observationConfiguration(io.tapstate.spi.store.PipelineIntentStore.ActuationReading before,
            String defaultSource, Map<String, ObservationCapture> sources) {
        requireOpen();
        if (!observationCollectionsInspected || before.configurationRevision().isEmpty() || sources.isEmpty() || sources.size() > 4
                || !MongoReadBudget.supportsSnapshotReads(connection.client())) return ObservationCheck.fallback();
        try {
            var facts = new MongoPipelineObservationConfig(connection.client(), connection.database(), bindings, artifacts)
                    .read(before, defaultSource, sources);
            requireOpen();
            return facts;
        } catch (RuntimeException failure) {
            requireOpen();
            if (failure instanceof TapstateException coded && coded.code() == IoError.DOCUMENT_TOO_LARGE)
                return ObservationCheck.fallback();
            throw failure;
        }
    }

    public io.tapstate.spi.store.PipelineKeyMoveWindows keyMoveWindows() {
        requireOpen();
        return new MongoKeyMoveWindowStore(connection.database(), this::requireOpen);
    }

    public io.tapstate.spi.store.PipelineIntentStore intents() {
        return pipelineIntentStore();
    }

    /** Reads the committed intent for the snapshot's already admitted CACHE observation. */
    public Optional<PipelineIntentSnapshot> loadSnapshotIntent(String pipelineId) {
        return pipelineIntentStore().loadForSnapshot(pipelineId);
    }

    /** A retained Stop completion permit requires a claimed convergence pass. */
    public Optional<PipelineIntentSnapshot> loadForStoppedRecheck(String pipelineId) {
        return pipelineIntentStore().loadForStoppedRecheck(pipelineId);
    }

    private MongoPipelineIntentStore pipelineIntentStore() {
        requireOpen();
        return new MongoPipelineIntentStore(connection.client(), connection.database(), clusterId, bindings,
                (MongoRequiredNoteStore) requiredNotes).guardedBy(this::requireOpen);
    }

    public io.tapstate.spi.store.PipelineStateRebuilds rebuilds() {
        requireOpen();
        return new MongoPipelineStateRebuilds(connection.client(), connection.database(), clusterId, bindings, artifacts, this::requireOpen);
    }

    public io.tapstate.spi.store.ConfigurationExportStore exports() {
        requireOpen();
        return new MongoConfigurationExportStore(connection.client(), connection.database(), clusterId, bindings, artifacts, this::requireOpen);
    }

    public io.tapstate.spi.store.ConfigurationImportStore imports() {
        requireOpen();
        return new MongoConfigurationImportStore(connection.client(),connection.database(),clusterId,bindings,artifacts,this::requireOpen);
    }

    synchronized MongoValidationPreparations validationPreparations() {
        requireOpen();
        StoreIo.run(() -> MongoValidationSchema.requireReady(connection.database(), true));
        if (validationPreparations == null) validationPreparations = new MongoValidationPreparations(connection.client(), connection.database(), clusterId, bindings, artifacts, this::requireOpen);
        return validationPreparations;
    }

    MongoValidationAdmissionStore validationAdmissions(MongoValidationPreparations.Permission original) {
        requireOpen();
        original.requireComplete();
        return new MongoValidationAdmissionStore(connection.client(), connection.database(), clusterId,
                this::requireOpen, new MongoValidationPreparations.Authority(original));
    }

    /** Configuration authoring remains CONFIG-only and never requires a running validation owner. */
    public io.tapstate.spi.store.ValidationTaskStore validationTasks(Runnable local) {
        return validationTaskDefinitions(local);
    }

    public record BoundValidationInputs(io.tapstate.spi.store.ValidationTaskStore.Inputs inputs, String defaultSourceId) {}

    public Optional<BoundValidationInputs> boundValidationInputs(io.tapstate.spi.store.ValidationReportAdmission.Task task,
            long revision, Runnable local) {
        return validationTaskDefinitions(local).boundInputs(task, revision, bindings);
    }

    private final MongoStructureProof unpreparedValidation = new MongoStructureProof();

    public io.tapstate.spi.store.ValidationTaskStore pollingValidationTasks(Runnable local) {
        requireOpen();
        Objects.requireNonNull(local).run();
        StoreIo.run(() -> MongoValidationSchema.requireReady(connection.database(), true, unpreparedValidation));
        return MongoValidationAdmissionStore.nativeTaskDefinitions(connection.client(), connection.database(), clusterId,
                () -> { requireOpen(); local.run(); }, artifacts);
    }

    private MongoValidationAdmissionStore.Definitions validationTaskDefinitions(Runnable local) {
        requireOpen(); Objects.requireNonNull(local).run();
        StoreIo.run(() -> MongoValidationSchema.requireReady(connection.database(), true));
        return MongoValidationAdmissionStore.nativeTaskDefinitions(connection.client(), connection.database(), clusterId,
                () -> { requireOpen(); local.run(); }, artifacts);
    }

    /** Retained CONFIG facts only; reading history neither creates a native preparation nor acquires an owner. */
    public io.tapstate.spi.store.ValidationReports validationReports(Runnable local){
        requireOpen();Objects.requireNonNull(local).run();StoreIo.run(()->MongoValidationSchema.requireReady(connection.database(),true));
        return new MongoValidationResultStore(connection.client(),connection.database(),clusterId,()->{requireOpen();local.run();});
    }

    /** Independent preparation only. The caller authenticates its command and supplies a pure local lifecycle guard. */
    public java.util.UUID currentValidationGeneration(String pipeline, io.tapstate.spi.store.CacheBusinessScope expected, Runnable local) {
        requireOpen(); Objects.requireNonNull(local).run();
        return validationPreparations().guardedBy(local).currentGeneration(pipeline, Objects.requireNonNull(expected));
    }

    /** Read-only signal for discarding a cached COUNT preparation. It grants no replacement authority. */
    public UUID observeCountValidationGeneration(String pipeline, CacheBusinessScope scope, MongoCacheDomain cache, Runnable local) {
        return StoreIo.call(() -> {
            requireOpen(); local.run();
            if (MongoValidationClaimObservation.lacksSnapshotRead(connection.client()))
                return currentValidationGeneration(pipeline, scope, local);
            var observation = new MongoValidationClaimObservation(connection.database(), bindings, scope, pipeline);
            var current = observation.configuration(true);
            cache.requireRecoveryTarget(observation.target(current));
            local.run(); requireOpen();
            return current.preparation().generation();
        });
    }

    /** Scoped physical readiness reuse. Durable fences still run at each mutation boundary. */
    public static <T> T duringValidationStartup(java.util.function.Supplier<T> work) {
        return MongoValidationSchema.duringStartup(Objects.requireNonNull(work));
    }

    /** Independent preparation only. The caller authenticates its command and supplies a pure local lifecycle guard. */
    public ValidationAccess prepareValidationAccess(String pipeline, io.tapstate.spi.store.CacheBusinessScope expected,
            MongoCacheDomain cache, io.tapstate.spi.store.WorkloadClaimFence node, Runnable local) {
        return prepareValidationAccess(pipeline, expected, cache, node, null, local);
    }

    public ValidationAccess prepareCountValidationAccess(String pipeline, CacheBusinessScope expected,
            MongoCacheDomain cache, io.tapstate.spi.store.WorkloadClaimFence node, long topologyRevision,
            java.time.Duration ttl, Runnable local) {
        return prepareValidationAccess(pipeline, expected, cache, node,
                new MongoValidationCachePreparations.InitialCountLease(topologyRevision, ttl), local);
    }

    private ValidationAccess prepareValidationAccess(String pipeline, CacheBusinessScope expected,
            MongoCacheDomain cache, io.tapstate.spi.store.WorkloadClaimFence node,
            MongoValidationCachePreparations.InitialCountLease count, Runnable local) {
        Objects.requireNonNull(local).run(); requireOpen(); Objects.requireNonNull(expected); Objects.requireNonNull(cache);
        if (node == null || node.key().type() != io.tapstate.spi.store.WorkloadClaimType.NODE_SESSION
                || !expected.clusterId().equals(node.key().clusterId())) throw MongoValidationPreparations.fenced();
        cache.requireRecoveryTarget(bindings.load().orElseThrow(MongoCachePipelineAccess::fenced));
        var cachePreparation = cache.validationPreparations(expected, local);
        var configuration = validationPreparations().guardedBy(local); var original = configuration.issue(pipeline, expected);
        var proof = cachePreparation.prepare(original, node, count);
        var completed = configuration.complete(original, proof);
        local.run(); requireOpen();
        return new ValidationAccess(this, cache, completed, local, proof.initialClaim(completed.subject()), null);
    }
    /** Observes a lease for task status without issuing a preparation or obtaining mutation authority. */
    public java.util.Optional<io.tapstate.spi.store.WorkloadClaimReading> observeValidationClaim(String pipeline,
            io.tapstate.spi.store.CacheBusinessScope scope, MongoCacheDomain cache, Runnable local) {
        return observeValidationClaim(pipeline, scope, cache, local, false,
                () -> loadValidationAccess(pipeline, scope, cache, local));
    }

    /** Selects a candidate without issuing a preparation on snapshot-capable stores. */
    public java.util.Optional<io.tapstate.spi.store.WorkloadClaimReading> routeValidationClaim(String pipeline,
            CacheBusinessScope scope, MongoCacheDomain cache, io.tapstate.spi.store.WorkloadClaimFence node, Runnable local) {
        return observeValidationClaim(pipeline, scope, cache, local, true,
                () -> prepareValidationAccess(pipeline, scope, cache, node, local));
    }

    private java.util.Optional<io.tapstate.spi.store.WorkloadClaimReading> observeValidationClaim(String pipeline,
            CacheBusinessScope scope, MongoCacheDomain cache, Runnable local, boolean routing,
            java.util.function.Supplier<ValidationAccess> legacyAccess) {
        var observation = new MongoValidationClaimObservation(connection.database(), bindings, scope, pipeline);
        return StoreIo.call(() -> {
            requireOpen(); local.run();
            if (MongoValidationClaimObservation.lacksSnapshotRead(connection.client()) || cache.lacksSnapshotRead()) {
                return legacyAccess.get().claims().read(io.tapstate.spi.store.ValidationClaims.key(scope.clusterId(), pipeline));
            }
            var original = observation.configuration(routing);
            cache.requireRecoveryTarget(observation.target(original));
            // A node cannot claim validation until preparation is COMPLETE.
            var reading = original.preparation().phase() == MongoValidationPreparationFacts.Phase.COMPLETE
                    ? cache.observeValidationClaim(observation, original.preparation().subject())
                    : java.util.Optional.<io.tapstate.spi.store.WorkloadClaimReading>empty();
            local.run(); requireOpen();
            if (observation.stillCurrent(original, routing)) return reading;
            if (routing) throw MongoValidationPreparations.fenced();
            return java.util.Optional.empty();
        });
    }

    /** Read-only access to an already completed original. Missing preparation is never initialized. */
    public ValidationAccess loadValidationAccess(String pipeline,io.tapstate.spi.store.CacheBusinessScope expected,MongoCacheDomain cache,Runnable local){
        Objects.requireNonNull(local).run();requireOpen();Objects.requireNonNull(expected);Objects.requireNonNull(cache);
        cache.requireRecoveryTarget(bindings.load().orElseThrow(MongoCachePipelineAccess::fenced));
        var original=validationPreparations().guardedBy(local).loadComplete(pipeline,expected);
        local.run();requireOpen();return new ValidationAccess(this,cache,original,local);
    }

    /** Fixed native preparation, not a renewable owner grant. Each caller still proves its exact owner/run. */
    public static final class ValidationAccess {
        private final MongoConfigurationDomain configuration;
        private final MongoCacheDomain cache;
        private final MongoValidationPreparations.Permission original;
        private final Runnable local;
        private final java.util.concurrent.atomic.AtomicReference<io.tapstate.spi.store.WorkloadClaim> initialCountClaim;
        private final io.tapstate.core.validation.ValidationOwner initialCountOwner;
        private final io.tapstate.core.validation.ValidationOwner countOwner;
        private ValidationAccess(MongoConfigurationDomain configuration, MongoCacheDomain cache,
                MongoValidationPreparations.Permission original, Runnable local) {
            this(configuration, cache, original, local, null, null);
        }
        private ValidationAccess(MongoConfigurationDomain configuration, MongoCacheDomain cache,
                MongoValidationPreparations.Permission original, Runnable local, io.tapstate.spi.store.WorkloadClaim initial,
                io.tapstate.core.validation.ValidationOwner countOwner) {
            this.configuration = configuration; this.cache = cache; this.original = original; this.local = local;
            this.initialCountClaim = new java.util.concurrent.atomic.AtomicReference<>(initial);
            this.initialCountOwner = initial == null ? null : io.tapstate.spi.store.ValidationClaims.owner(pipelineId(), initial);
            this.countOwner = countOwner;
        }
        public Optional<io.tapstate.spi.store.WorkloadClaim> takeInitialCountClaim() {
            requireOpen();
            return Optional.ofNullable(initialCountClaim.getAndSet(null));
        }
        public record CountTenure(io.tapstate.spi.store.WorkloadClaim claim, io.tapstate.spi.store.WorkloadClaimStore claims,
                ValidationAccess access) {}

        public Optional<CountTenure> acquireCountTenure(io.tapstate.spi.store.WorkloadClaimFence node,
                long topologyRevision, java.time.Duration ttl) {
            requireOpen();
            if (node.key().type() != io.tapstate.spi.store.WorkloadClaimType.NODE_SESSION
                    || !node.key().clusterId().equals(scope().clusterId()) || !node.key().resourceId().equals(node.owner().nodeId()))
                throw MongoValidationPreparations.fenced();
            var store = cache.validationCountClaims(original, local);
            var initial = takeInitialCountClaim()
                    .filter(claim -> claim.owner().equals(node.owner()) && claim.topologyRevision() == topologyRevision);
            if (initial.isPresent()) {
                return initial.map(claim -> new CountTenure(claim, store,
                        countAccess(io.tapstate.spi.store.ValidationClaims.owner(pipelineId(), claim))));
            }
            var key = io.tapstate.spi.store.ValidationClaims.key(scope().clusterId(), pipelineId());
            return store.acquireValidationExecution(key, node.owner(), topologyRevision, ttl,
                    claim -> original.registerCountOwner(io.tapstate.spi.store.ValidationClaims.owner(pipelineId(), claim)))
                    .map(claim -> new CountTenure(claim, store,
                            countAccess(io.tapstate.spi.store.ValidationClaims.owner(pipelineId(), claim))));
        }

        public ValidationAccess forManualCount(io.tapstate.core.validation.ValidationOwner selected) {
            requireOpen();
            if (!selected.equals(initialCountOwner)) {
                var key = io.tapstate.spi.store.ValidationClaims.key(scope().clusterId(), pipelineId());
                var current = claims().read(key).filter(io.tapstate.spi.store.WorkloadClaimReading::leased)
                        .orElseThrow(MongoValidationPreparations::fenced);
                if (!selected.equals(io.tapstate.spi.store.ValidationClaims.owner(pipelineId(), current.claim())))
                    throw MongoValidationPreparations.fenced();
                original.registerCountOwner(selected);
            }
            return countAccess(selected);
        }
        private ValidationAccess countAccess(io.tapstate.core.validation.ValidationOwner selected) {
            return new ValidationAccess(configuration, cache, original, local, null, selected);
        }
        public String pipelineId() { return original.subject().pipelineId(); }
        public io.tapstate.spi.store.CacheBusinessScope scope() { return original.subject().scope(); }
        public java.util.UUID generation() { return original.subject().generation(); }
        public java.util.UUID preparationId() { return original.subject().preparationId(); }
        private void requireOpen() { configuration.requireOpen(); local.run(); }
        public void requireCurrent() { requireOpen(); original.requireComplete(); }
        public io.tapstate.spi.store.WorkloadClaimStore claims() { requireOpen(); return cache.validationClaims(original, local); }
        public io.tapstate.spi.store.ValidationControlStore control() { requireOpen(); return cache.validationControl(original, countOwner, local); }

        public record ClosedCountLedger(io.tapstate.core.validation.ValidationOwner owner, long countingGeneration) {}

        /** A read-only observation for choosing a tenure. All subsequent writes still recheck their fences. */
        public Optional<ClosedCountLedger> observeClosedCountLedger(io.tapstate.core.validation.ValidationOwner current) {
            requireOpen();
            if (!current.equals(countOwner)) throw MongoValidationPreparations.fenced();
            var observation = new MongoValidationClaimObservation(configuration.connection.database(),
                    configuration.bindings, scope(), pipelineId());
            return cache.observeClosedCountLedger(observation, original.subject(), current);
        }

        public record CountHandles(io.tapstate.spi.store.ValidationReports reports,
                io.tapstate.spi.store.ValidationReportAdmission admissions, io.tapstate.spi.store.ValidationControlStore control) {}

        /** These handles retain the exact preparation and owner. Their operations still enforce durable fences. */
        public Optional<CountHandles> countHandles() {
            requireOpen();
            if (countOwner == null) return Optional.empty();
            var client = configuration.connection.client();
            var database = configuration.connection.database();
            var authority = new MongoValidationPreparations.Authority(original, countOwner);
            return Optional.of(new CountHandles(
                    new MongoValidationResultStore(client, database, configuration.clusterId, this::requireOpen,
                            new MongoValidationPreparations.Authority(original)),
                    new MongoValidationAdmissionStore(client, database, configuration.clusterId, this::requireOpen, authority,
                            configuration.requireValidationHandoff),
                    cache.validationControlHandle(authority, local)));
        }
        /** A read-only negative check for obsolete rights. An active slot or an older
         * permission still requires the ordinary fenced recovery and cleanup path. */
        public Optional<ClosedCountLedger> settledRowLedger(io.tapstate.core.validation.ValidationOwner owner) {
            requireOpen();
            if (countOwner != null || !pipelineId().equals(owner.pipelineId())) throw MongoValidationPreparations.fenced();
            var observed = new MongoValidationClaimObservation(configuration.connection.database(),
                    configuration.bindings, scope(), pipelineId());
            var ledger = cache.observeClosedCountLedger(observed, original.subject(), owner);
            if (ledger.isEmpty()) return ledger;
            var store = new MongoValidationAdmissionStore(configuration.connection.client(), configuration.connection.database(),
                    configuration.clusterId, this::requireOpen, new MongoValidationPreparations.Authority(original));
            boolean current = store.transaction(session -> store.rowPermissionsCurrent(session, owner));
            if (!current) return Optional.empty();
            // Confirm the same live owner and closed ledger after the independent CONFIG read.
            var checked = cache.observeClosedCountLedger(observed, original.subject(), owner);
            requireOpen();
            return ledger.equals(checked) ? checked : Optional.empty();
        }

        /** Preserve ordinary owner authority. Only the two handshakes for a manual scan combine their reads. */
        public io.tapstate.spi.store.ValidationControlStore manualOperatorControl(
                io.tapstate.core.validation.ValidationRunIdentity original) {
            var current = control();
            return current instanceof MongoValidationControlStore store
                    ? store.forManualRows(java.util.Objects.requireNonNull(original)) : current;
        }

        public io.tapstate.spi.store.ValidationControlStore manualRowsControl() {
            var current = control();
            return current instanceof MongoValidationControlStore store ? store.forManualRows(null) : current;
        }

        /** Control construction verifies the complete preparation, binding, cache scope and schema.
         * Sibling handles share that construction proof only. Each operation still enters its own fence. */
        public CountHandles manualRowsHandles() {
            var control = manualRowsControl();
            var client = configuration.connection.client();
            var database = configuration.connection.database();
            var authority = new MongoValidationPreparations.Authority(original);
            return new CountHandles(
                    new MongoValidationResultStore(client, database, configuration.clusterId, this::requireOpen, authority),
                    new MongoValidationAdmissionStore(client, database, configuration.clusterId, this::requireOpen, authority),
                    control);
        }

        public boolean settledManualHistory(io.tapstate.spi.store.WorkloadClaimFence node,
                io.tapstate.spi.store.ValidationTaskStore.Snapshot saved, io.tapstate.core.validation.ValidationRunSpec spec) {
            return !spec.task().hasOperatorBindings() && settledFullHistory(node, saved, spec, true);
        }

        /** Internal single-member startup check. No proof is carried across transactions or requests. */
        public boolean settledFullHistory(io.tapstate.spi.store.WorkloadClaimFence node,
                io.tapstate.spi.store.ValidationTaskStore.Snapshot saved, io.tapstate.core.validation.ValidationRunSpec spec) {
            return settledFullHistory(node, saved, spec, false);
        }

        private boolean settledFullHistory(io.tapstate.spi.store.WorkloadClaimFence node,
                io.tapstate.spi.store.ValidationTaskStore.Snapshot saved, io.tapstate.core.validation.ValidationRunSpec spec,
                boolean manual) {
            if (saved.closed() || !pipelineId().equals(saved.task().pipelineId())
                    || spec.mode() != io.tapstate.core.validation.ValidationMode.FULL
                    || spec.method() != io.tapstate.core.validation.ValidationMethod.FULL_COLUMN
                    || !spec.task().equals(saved.comparison())) return false;
            int keep = saved.settings().full().historyLimit();
            if (!(history() instanceof MongoValidationControlStore controls)) return false;
            var statuses = controls.settledFull(node, saved.task(), spec, keep);
            if (statuses.isEmpty() || !(reports() instanceof MongoValidationResultStore reports)) return false;
            var retention = new io.tapstate.spi.store.ValidationReports.Retention(saved.task(), spec.mode(), keep, statuses.get());
            if (spec.task().hasOperatorBindings() && statuses.get().stream()
                    .anyMatch(status -> status.run().admission().configurationRevision() != saved.revision())) return false;
            if (!reports.matchesSettledFull(retention, spec, manual, saved.revision())) return false;
            if (manual) return true;
            var result = reports.retain(retention);
            return !result.blocked() && result.removed() == 0 && result.retained() == statuses.get().size();
        }

        public io.tapstate.spi.store.ValidationRunHistory history() { requireOpen(); return cache.validationHistory(original, local); }
        public io.tapstate.spi.store.ValidationReportAdmission admissions() {
            requireCurrent(); return new MongoValidationAdmissionStore(configuration.connection.client(), configuration.connection.database(), configuration.clusterId,
                    () -> { configuration.requireOpen(); local.run(); }, new MongoValidationPreparations.Authority(original, countOwner),
                    configuration.requireValidationHandoff);
        }
        public io.tapstate.spi.store.ValidationResultStore results() {
            requireCurrent(); return new MongoValidationResultStore(configuration.connection.client(), configuration.connection.database(), configuration.clusterId,
                    () -> { configuration.requireOpen(); local.run(); }, new MongoValidationPreparations.Authority(original, countOwner));
        }
        public io.tapstate.spi.store.ValidationReports reports(){
            requireCurrent();return new MongoValidationResultStore(configuration.connection.client(),configuration.connection.database(),configuration.clusterId,
                    ()->{configuration.requireOpen();local.run();},new MongoValidationPreparations.Authority(original));
        }
        /** Read-only fast path. Older open permissions still use the guarded cross-domain cleanup. */
        public boolean countPermissionsCurrent(io.tapstate.core.validation.ValidationOwner current) {
            requireOpen();
            if (countOwner == null || !countOwner.equals(current)) throw MongoValidationPreparations.fenced();
            var admissions = new MongoValidationAdmissionStore(configuration.connection.client(), configuration.connection.database(),
                    configuration.clusterId, this::requireOpen, new MongoValidationPreparations.Authority(original, countOwner));
            return admissions.transaction(session -> admissions.countPermissionsCurrent(session, current));
        }

        /** Only old-tenure CONFIG rights are revoked; current requests and saved task definitions remain intact. */
        public boolean closeObsoletePermissions(io.tapstate.core.validation.ValidationOwner current, int maximum) {
            var control = control(); control.snapshot(Objects.requireNonNull(current));
            requireCurrent();
            var admissions = new MongoValidationAdmissionStore(configuration.connection.client(), configuration.connection.database(), configuration.clusterId,
                    () -> { configuration.requireOpen(); local.run(); }, new MongoValidationPreparations.Authority(original));
            boolean complete = admissions.transaction(session -> admissions.closeObsoletePermissionsInTransaction(session, current, maximum));
            control.snapshot(current); requireCurrent(); return complete;
        }
    }

    /** Bounded metadata retirement for an original native deletion. No production preparation or business IO. */
    public boolean retireValidation(io.tapstate.spi.store.PipelineRetirementPreparation original, MongoCacheDomain cache,
            io.tapstate.spi.store.WorkloadClaimFence node, Runnable local) {
        Objects.requireNonNull(local).run(); requireOpen();
        var fast = new MongoValidationPreparations(connection.client(), connection.database(), clusterId,
                bindings, artifacts, () -> { requireOpen(); local.run(); });
        if (fast.tryFastRetireUnissued(original)) {
            return true;
        }
        boolean enabled = StoreIo.call(() -> {
            var schema = SystemCollections.SCHEMA_MIGRATIONS.on(connection.database()).find(new Document("_id", "config")).first();
            if (!MongoValidationSchema.configurationHasValidation(connection.database(), schema)) return false;
            MongoValidationSchema.requireReady(connection.database(), true); return true;
        });
        if (!enabled) { MongoPipelineRetirements.requireOriginalPending(original); return true; }
        var preparation = validationPreparations().guardedBy(local);
        var closing = preparation.forRetirement(original);
        if (!preparation.closeReports(closing, 20)) return false;
        preparation.requireReportsClosed(closing); var state = closing.requireCurrent();
        if (state.phase() == MongoValidationPreparationFacts.Phase.CLOSED) return true;
        if (state.subject() == null) { preparation.finishClose(closing, null); return true; }
        var controls = cache.validationPreparations(state.subject().scope(), local);
        var result = controls.cancel(closing, node);
        if (result.requireResult(state.subject()).outcome() == MongoValidationPreparationFacts.Outcome.PREPARED) {
            var cleanup = controls.cleanupOwner(closing, node, java.time.Duration.ofSeconds(30));
            var authority = io.tapstate.spi.store.ValidationClaims.owner(state.subject().pipelineId(), cleanup);
            var current = cache.validationControl(closing, local);
            var reports = new MongoValidationResultStore(connection.client(), connection.database(), clusterId,
                    () -> { requireOpen(); local.run(); }, new MongoValidationPreparations.Authority(closing));
            for (var run : controls.activeRuns(closing, 20)) {
                local.run(); reports.seal(run.report());
                current.terminateLostOwner(new io.tapstate.spi.store.ValidationControlStore.LostOwner(authority, run, run.report()));
            }
            result = controls.cancel(closing, node);
            if (result.requireResult(state.subject()).outcome() == MongoValidationPreparationFacts.Outcome.PREPARED) return false;
        }
        preparation.finishClose(closing, result); local.run(); return true;
    }

    public PipelineDraftStore drafts() { return drafts; }

    public io.tapstate.spi.store.RequiredDeadLetterStore requiredDeadLetters() {
        return new MongoRequiredDeadLetterStore(connection.client(), connection.database(), clusterId);
    }

    public FirstAdminStore firstAdmin() { return firstAdmin; }

    public UserStore users() { return firstAdmin.users(); }

    public TokenStore tokens() { return security.tokens(); }
    public TokenStore tokens(MongoReadBudget budget) { requireOpen(); return security.tokens(Objects.requireNonNull(budget)); }

    public AuditStore audit() { return security.audit(); }

    public ClusterIdentityStore clusterIdentity() { return security.clusterIdentity(); }

    /** Rolls back sessions tagged with this departed boot on the original configuration server. */
    public int endTransactionsLeftOpenBy(String processId) {
        requireOpen();
        return connection.endTransactionsLeftOpenBy(processId);
    }

    @Override
    public void close() {
        synchronized (this) {
            closed.set(true);
            if (alertSchemaVerifier != null) alertSchemaVerifier.shutdownNow();
        }
        connection.close();
    }

    private void requireOpen() {
        if (closed.get()) throw new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
    }

    private static MongoCollection<Document> durable(MongoCollection<Document> collection) {
        return collection.withReadPreference(ReadPreference.primary()).withReadConcern(ReadConcern.MAJORITY)
                .withWriteConcern(WriteConcern.MAJORITY.withJournal(true));
    }

    private static TapstateException unreadable(String id, String field) {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", id, "field", field), null);
    }

    boolean fenceAlertKey(ClientSession session,String keyId,Document checkedKey) {
        requireOpen();
        if(!session.hasActiveTransaction())throw new IllegalStateException("original transaction required");
        return configurationKey.fenceWrite(new SourceConfigWriteScope(session),keyId,checkedKey);
    }

    String alertReadKeyId(Document row) {
        requireOpen();
        return configurationKey.requireCurrent(row).activeKeyId();
    }

    String alertReadKeyId(ClientSession session){requireOpen();return configurationKey.readCurrent(session).activeKeyId();}

    /** One persistent key, with no node-session ACK, rotation state or cache access. */
    private static final class PersistentKey implements SourceConfigCipherProvider.Snapshot {
        private static final String SOURCE_WRITE_FENCE = "sourceWriteFence";
        private final MongoCollection<Document> keys;
        private final String clusterId;
        private final SourceConfigCipher cipher;

        private PersistentKey(MongoDatabase database, String clusterId, Document original) {
            this.keys = durable(SystemCollections.CLUSTER_KEYS.on(database));
            this.clusterId = clusterId;
            this.cipher = decode(original);
        }

        @Override
        public SourceConfigCipher current() {
            return cipher;
        }

        SourceConfigCipher readCurrent(ClientSession session){
            return requireCurrent(keys.find(session,new Document("_id",CLUSTER_ROW_ID)).first());
        }

        @Override public SourceConfigCipher requireCurrent(Document row) {
            SourceConfigCipher observed = decode(row);
            if (!cipher.activeKeyId().equals(observed.activeKeyId())) throw invalidKey();
            return observed;
        }

        /** The same-session fence below verifies this original immutable key before any write commits. */
        @Override public SourceConfigCipher currentForWrite() { return cipher; }

        @Override
        public SourceConfigCipher refresh() {
            SourceConfigCipher observed = StoreIo.call(() -> decode(keys.find(new Document("_id", CLUSTER_ROW_ID)).first()));
            if (!cipher.activeKeyId().equals(observed.activeKeyId())) throw invalidKey();
            return observed;
        }

        @Override public SourceConfigCipher refresh(MongoReadBudget budget) {
            SourceConfigCipher observed = StoreIo.call(() -> {
                SourceConfigCipher value = decode(keys.withTimeout(budget.operationMillis(), java.util.concurrent.TimeUnit.MILLISECONDS)
                        .find(new Document("_id", CLUSTER_ROW_ID)).first());
                budget.remainingMillis();
                return value;
            });
            if (!cipher.activeKeyId().equals(observed.activeKeyId())) throw invalidKey();
            return observed;
        }

        @Override
        public boolean requiresWriteFence() {
            return true;
        }

        @Override
        public boolean fenceWrite(SourceConfigWriteScope scope, String keyId) {
            if (!scope.session().hasActiveTransaction())
                return fenceWrite(scope, keyId, keys.find(scope.session(), new Document("_id", CLUSTER_ROW_ID)).first());
            if (!cipher.activeKeyId().equals(keyId)) throw invalidKey();
            var original = keys.findOneAndUpdate(scope.session(), writeFenceFilter(keyId),
                    new Document("$inc", new Document(SOURCE_WRITE_FENCE, 1L)));
            // Validate the exact key that advanced in this transaction. An invalid pre-image aborts it.
            if (!keyId.equals(decode(original).activeKeyId())) throw invalidKey();
            return true;
        }

        @Override
        public boolean verifyKeyInTransaction(SourceConfigWriteScope scope, String keyId) {
            if (!cipher.activeKeyId().equals(keyId)) throw invalidKey();
            var observed = decode(keys.find(scope.session(), new Document("_id", CLUSTER_ROW_ID)).first());
            if (!keyId.equals(observed.activeKeyId())) throw invalidKey();
            return true;
        }

        private boolean fenceWrite(SourceConfigWriteScope scope,String keyId,Document checkedKey) {
            SourceConfigCipher observed = decode(checkedKey);
            if (!cipher.activeKeyId().equals(keyId) || !keyId.equals(observed.activeKeyId())) throw invalidKey();
            return keys.updateOne(scope.session(), writeFenceFilter(keyId),
                    new Document("$inc", new Document(SOURCE_WRITE_FENCE, 1L))).getModifiedCount() == 1;
        }

        private static Document writeFenceFilter(String keyId) {
            // A missing legacy counter initializes on first use. A bounded integer always advances by one.
            String fenceField = "$" + SOURCE_WRITE_FENCE;
            var fenceType = new Document("$type", fenceField);
            var advanceable = new Document("$or", List.of(
                    new Document("$eq", List.of(fenceType, "missing")),
                    new Document("$and", List.of(
                            new Document("$in", List.of(fenceType, List.of("int", "long"))),
                            new Document("$gte", List.of(fenceField, 0L)),
                            new Document("$lt", List.of(fenceField, Long.MAX_VALUE))))));
            return new Document("_id", CLUSTER_ROW_ID).append("keyId", keyId).append(EXPRESSION_STAGE, advanceable);
        }

        private SourceConfigCipher decode(Document document) {
            if (document == null || !clusterId.equals(document.get("clusterId"))
                    || !Integer.valueOf(1).equals(document.get("formatVersion"))
                    || !(document.get("keyId") instanceof String keyId)
                    || !(document.get("material") instanceof String material)) throw invalidKey();
            byte[] bytes;
            try {
                bytes = Base64.getUrlDecoder().decode(material);
            } catch (IllegalArgumentException invalid) {
                throw invalidKey();
            }
            try {
                if (bytes.length != 32 || !keyId.equals(SourceConfigCipher.fingerprint(bytes))) throw invalidKey();
                return new SourceConfigCipher(bytes);
            } finally {
                Arrays.fill(bytes, (byte) 0);
            }
        }

        private static TapstateException invalidKey() {
            return new TapstateException(StoreError.SOURCE_CONFIG_KEYRING_INVALID, Map.of(), null);
        }
    }

    /** Explicit offline, resumable coverage of existing validation task rows. No ordinary access calls it. */
    public static final class ValidationScheduledPreparation implements AutoCloseable {
        public record Status(String operation, boolean ready, long initializedTasks) {}
        private static final TransactionOptions TRANSACTION = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
                .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
        private final MongoConnection connection;
        private final MongoStorageBindingStore bindings;
        private final String cluster;
        private final UUID operation;
        private final io.tapstate.spi.store.CachePreparation preparation;
        private final java.time.Duration timeout;
        private volatile boolean closed;

        private ValidationScheduledPreparation(MongoConnection connection, String cluster, UUID operation, java.time.Duration timeout) {
            this.connection = connection; this.cluster = Objects.requireNonNull(cluster); this.operation = Objects.requireNonNull(operation); this.timeout = timeout;
            bindings = MongoConfigurationDomain.maintenanceBindings(connection, cluster);
            preparation = bindings.cachePreparation().orElseThrow(MongoValidationSchema::refused);
        }

        public static ValidationScheduledPreparation open(MongoConnectionSettings settings, String cluster, UUID operation) {
            var connection = MongoConnection.forConfiguration(settings);
            try {
                connection.verifyConnectivity();
                var handle = new ValidationScheduledPreparation(connection, cluster, operation, settings.serverSelectionTimeout());
                handle.verifyOffline(); handle.begin(); return handle;
            } catch (RuntimeException | Error failure) { connection.close(); throw failure; }
        }

        private void verifyOffline() {
            var original = bindings.load().orElseThrow(MongoValidationSchema::refused);
            String birth = transaction(session -> {
                var schema = SystemCollections.SCHEMA_MIGRATIONS.on(connection.database()).find(session, new Document("_id", "config")).first();
                return MongoValidationSchema.requireConfiguration(schema, "READY").getString("operationId");
            });
            try (var cache = MongoCacheDomain.connect(original.cache(), timeout, "validation-scheduled-maintenance")) {
                cache.requireRecoveryTarget(original);
                cache.verifyStoppedValidationMaintenance(preparation, birth);
            }
        }

        private void begin() {
            transaction(session -> {
                var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(connection.database());
                var schema = schemas.find(session, new Document("_id", "config")).first();
                var marker = MongoValidationSchema.requireConfiguration(schema, "READY");
                if (!preparation.businessScope().equals(MongoValidationSchema.scope(marker))) throw MongoValidationSchema.refused();
                if (Integer.valueOf(2).equals(marker.get("formatVersion"))) { requireOperation(marker); return null; }
                // The shared CONFIG revision write conflicts with every supported concurrent authoring/admission.
                ConfigurationVersion.advance(session, SystemCollections.CONFIGURATION_VERSION.on(connection.database()), connection.client());
                MongoValidationAdmissionStore.verifyScheduledUpgradeRows(session, connection.database(), cluster, false);
                var next = new Document(marker).append("formatVersion", 2)
                        .append("scheduledAdmission", MongoValidationSchema.scheduledMarker(operation.toString(), "PREPARING", null, 0));
                replaceMarker(session, marker, next); return null;
            });
        }

        /** Each original transaction converts at most one bounded row and advances its cursor together. */
        public Status advance(int maximumTasks) {
            if (maximumTasks < 1 || maximumTasks > 20) throw new IllegalArgumentException("maintenance batch must contain 1 to 20 tasks");
            verifyOffline(); Status result = null;
            for (int index = 0; index < maximumTasks; index++) {
                result = transaction(session -> {
                    var database = connection.database(); var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(database);
                    var schema = schemas.find(session, new Document("_id", "config")).first();
                    var marker = MongoValidationSchema.requireConfiguration(schema, "READY"); var upgrade = requireOperation(marker);
                    if ("READY".equals(upgrade.get("phase"))) return status(upgrade);
                    ConfigurationVersion.advanceScheduledPreparation(session, database, operation.toString());
                    var progress = MongoValidationAdmissionStore.advanceScheduledUpgradeTask(session, database, cluster, operation.toString(), upgrade);
                    var cursor = progress.cursor(); long initialized = progress.initialized(); String phase = progress.phase();
                    var next = new Document(marker).append("scheduledAdmission", MongoValidationSchema.scheduledMarker(operation.toString(), phase, cursor, initialized));
                    replaceMarker(session, marker, next); return status(next.get("scheduledAdmission", Document.class));
                });
                if (result.ready()) return result;
            }
            return result;
        }

        private Document requireOperation(Document marker) {
            var upgrade = marker.get("scheduledAdmission", Document.class);
            if (!Integer.valueOf(2).equals(marker.get("formatVersion")) || upgrade == null || !operation.toString().equals(upgrade.get("operationId"))) throw MongoValidationSchema.refused();
            return upgrade;
        }
        private void replaceMarker(ClientSession session, Document original, Document next) {
            MongoValidationSchema.validateMarker(next);
            if (SystemCollections.SCHEMA_MIGRATIONS.on(connection.database()).updateOne(session, new Document("_id", "config").append("validation", original),
                    new Document("$set", new Document("validation", next))).getMatchedCount() != 1) throw MongoValidationSchema.refused();
        }
        private Status status(Document upgrade) { return new Status(operation.toString(), "READY".equals(upgrade.get("phase")), upgrade.getLong("initializedTasks")); }
        private <T> T transaction(Function<ClientSession, T> work) {
            return StoreIo.call(() -> {
                if (closed) throw MongoValidationSchema.refused();
                try (var session = connection.client().startSession()) {
                    return session.withTransaction(() -> {
                        if (closed) throw MongoValidationSchema.refused();
                        var identity = SystemCollections.CONFIG_CLUSTER_IDENTITY.on(connection.database()).find(session, new Document("_id", CLUSTER_ROW_ID)).first();
                        if (identity == null || !cluster.equals(identity.get("clusterId")) || !MongoConfigurationDomain.LAYOUT.equals(identity.get(LAYOUT_ID_FIELD))
                                || !bindings.cachePreparationForTransaction(session).filter(preparation::equals).isPresent()) throw MongoValidationSchema.refused();
                        MongoValidationSchema.verify(connection.database(), MongoValidationSchema.CONFIG);
                        return work.apply(session);
                    }, TRANSACTION);
                }
            });
        }
        @Override public void close() { closed = true; connection.close(); }
    }
}
