package io.tapstate.adapters.mongostore;

import io.tapstate.spi.store.CacheBusinessScope;

import com.mongodb.MongoCommandException;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.CachePreparation;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageBindingStore;
import io.tapstate.spi.store.StorageSetupScope;
import org.bson.Document;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/** Configuration-only binding publication; it neither opens a cache client nor enables a running member. */
public final class MongoStorageBindingStore implements StorageBindingStore {
    private static final String SINGLETON_ID = "cluster";
    private static final String BINDING_VERSION = "bindingVersion";
    private static final String SYSTEM_ROLE_FIELD = "systemRole";
    private static final String PROJECT_STAGE = "$project";
    private static final String SETUP_SLOT = "setup";
    private static final String BINDING_SLOT = "binding";
    private static final String RECOVERY_SLOT = "recovery";
    private static final String GLOBAL_NOTE_NAMESPACE = "pdk.global-state";
    private static final String NAMESPACE_FIELD = "namespace";
    private static final String DEFAULT_SOURCE_ID_FIELD = "defaultSourceId";
    private static final String LOOKUP_STAGE = "$lookup";
    private static final String MATCH_STAGE = "$match";
    private static final String PIPELINE_SLOT = "pipeline";
    private static final String LIMIT_STAGE = "$limit";
    private static final String OPERATION_ID_FIELD = "operationId";
    private static final String INSTALLATION_ID_FIELD = "installationId";
    private static final String SOURCE_HASH_FIELD = "sourceHash";
    private static final String CLUSTER_ID_FIELD = "clusterId";
    private static final String LAYOUT_ID_FIELD = "layoutId";
    private static final String GENERATION_FIELD = "generation";
    private static final String IDENTITY_SLOT = "identity";
    private static final String CONNECTOR_IDENTITY_SLOT = "connectorIdentity";
    private static final String INTENT_SLOT = "intent";
    private static final String MAPPING_SLOT = "mapping";

    static final String BOUND = "STORAGE_BOUND";
    static final String DEFAULT_ROLE = "DEFAULT_TARGET";
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder()
            .readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private final MongoClient client;
    private final MongoDatabase database;
    private final MongoCollection<Document> bindings;
    private final MongoCollection<Document> identity;
    private final MongoCollection<Document> setup;
    private final MongoCollection<Document> sources;
    private final List<MongoCollection<Document>> otherResources;
    private final MongoCollection<Document> versions;
    private final MongoCollection<Document> noteScopes;
    private final SourceConfigCipherProvider ciphers;
    private final EncryptedArtifactCodec codec;
    private final Runnable requireActive;

    MongoStorageBindingStore(MongoClient client, MongoDatabase database, SourceConfigCipherProvider ciphers) {
        this.client = Objects.requireNonNull(client, "client");
        this.database = Objects.requireNonNull(database, "database");
        this.bindings = durable(SystemCollections.STORAGE_BINDING.on(database));
        this.identity = durable(SystemCollections.CONFIG_CLUSTER_IDENTITY.on(database));
        this.setup = durable(SystemCollections.STORAGE_SETUP.on(database));
        this.sources = durable(SystemCollections.SOURCES.on(database));
        this.otherResources = List.of(durable(SystemCollections.PIPELINES.on(database)),
                durable(SystemCollections.TRANSFORM_DEFINITIONS.on(database)), durable(SystemCollections.VIEW_DEFINITIONS.on(database)),
                durable(SystemCollections.SERVE_DEFINITIONS.on(database)));
        this.versions = durable(SystemCollections.CONFIGURATION_VERSION.on(database));
        this.noteScopes = durable(SystemCollections.PDK_NOTE_SCOPES.on(database));
        this.ciphers = Objects.requireNonNull(ciphers, "ciphers");
        this.codec = new EncryptedArtifactCodec(ciphers);
        this.requireActive = () -> {};
    }

    private MongoStorageBindingStore(MongoStorageBindingStore original, Runnable guard) {
        this.client = original.client;
        this.database = original.database;
        this.bindings = original.bindings;
        this.identity = original.identity;
        this.setup = original.setup;
        this.sources = original.sources;
        this.otherResources = original.otherResources;
        this.versions = original.versions;
        this.noteScopes = original.noteScopes;
        this.ciphers = original.ciphers;
        this.codec = original.codec;
        this.requireActive = () -> { original.requireActive.run(); guard.run(); };
    }

    private boolean hasOtherResource(ClientSession session, String id) {
        return otherResources.stream().anyMatch(table -> table.find(session, new Document("_id", id)).first() != null);
    }

    @Override public StorageBindingStore guardedBy(Runnable guard) {
        return new MongoStorageBindingStore(this, Objects.requireNonNull(guard, "guard"));
    }

    /** Install only on the controlled setup path; normal opens never create or repair indexes. */
    static void prepareIndex(MongoDatabase database) {
        StoreIo.run(() -> IndexEnsure.createIfAbsent(SystemCollections.SOURCES.on(database),
                SystemCollections.SOURCES.indexes().getFirst()));
    }

    private void verifyIndex() {
        verifyIndex(sources);
    }

    private static void verifyIndex(MongoCollection<Document> sources) {
        var declared = SystemCollections.SOURCES.indexes().getFirst();
        Document index = IndexEnsure.existing(sources, declared);
        if (index == null || !Boolean.TRUE.equals(index.get("unique"))
                || !new Document("systemRole", 1).equals(index.get("key"))
                || !Document.parse(declared.partialFilterJson()).equals(index.get("partialFilterExpression"))) {
            throw unreadable();
        }
    }

    @Override public Optional<StorageBinding> load() {
        return MongoStructureFailureScope.call(client, null, () -> StoreIo.call(() -> {
            requireActive.run();
            return transaction(session -> load(session).map(Loaded::binding));
        }));
    }

    @Override public Optional<CachePreparation> cachePreparation() {
        return MongoStructureFailureScope.call(client, null, () -> StoreIo.call(() -> {
            requireActive.run();
            return transaction(session -> load(session).map(Loaded::cachePreparation));
        }));
    }
    MongoStorageRecoveryStore.Authentication authenticationRecovery() {
        return StoreIo.call(() -> transaction(session -> {
            var binding = requireAuthenticationRecoveryConfiguration(session);
            return MongoStorageRecoveryStore.authentication(session, database, binding);
        }));
    }
    MongoStorageRecoveryStore.Authentication reserveAuthenticationRecovery(CachePreparation original) {
        String operation = java.util.UUID.randomUUID().toString(), incarnation = java.util.UUID.randomUUID().toString();
        return StoreIo.call(() -> transaction(session -> {
            var binding = requireAuthenticationRecoveryConfiguration(session); cipherForWrite(session);
            return MongoStorageRecoveryStore.reserve(session, database, binding, original, operation, incarnation);
        }));
    }
    void requireAuthenticationRecoveryPending(CachePreparation original) {
        StoreIo.call(() -> transaction(session -> {
            var binding = requireAuthenticationRecoveryConfiguration(session);
            var current = MongoStorageRecoveryStore.authentication(session, database, binding);
            if (!current.pending() || !current.preparation().equals(original)) throw refused();
            return null;
        }));
    }
    CachePreparation publishAuthenticationRecovery(CachePreparation original) {
        return StoreIo.call(() -> transaction(session -> {
            var binding = requireAuthenticationRecoveryConfiguration(session); cipherForWrite(session);
            return MongoStorageRecoveryStore.publish(session, database, binding, original);
        }));
    }
    void requireAuthenticationPublished(CachePreparation original) {
        StoreIo.call(() -> transaction(session -> { requireAuthenticationPublished(session, original); return null; }));
    }
    void requireAuthenticationPublished(CachePreparation original, Duration budget) {
        requireAuthenticationPublished(original, new MongoReadBudget(budget));
    }
    void requireAuthenticationPublished(CachePreparation original, MongoReadBudget budget) {
        if (original.authScope().mode() == StorageBinding.Mode.CLOUD && MongoReadBudget.supportsSnapshotReads(client)
                && MongoStructureFailureScope.call(client, budget,
                        () -> StoreIo.call(() -> auditPublishedSnapshot(original, budget))).booleanValue()) {
            return;
        }
        budget.transaction(client, session -> {
            requireActive.run();
            requireAuthenticationPublished(session, original);
            requireActive.run();
            return null;
        });
    }
    /** Each check takes a fresh snapshot, including the original full binding and default-source audit. */
    private boolean auditPublishedSnapshot(CachePreparation original, MongoReadBudget budget) {
        requireActive.run();
        try (var session = client.startSession(com.mongodb.ClientSessionOptions.builder().snapshot(true).build())) {
            var audited = auditedSnapshot(session, budget);
            if (audited.isEmpty()) return false;
            var authentication = audited.orElseThrow().recovery().authentication();
            if (authentication.pending() || !original.equals(authentication.preparation())) throw refused();
            budget.requireRemaining();
            requireActive.run();
            return true;
        }
    }

    Optional<String> managedDefaultSourceId() {
        if (!MongoReadBudget.supportsSnapshotReads(client)) return load().map(StorageBinding::defaultSourceId);
        return MongoStructureFailureScope.call(client, null, () -> StoreIo.call(() -> {
            requireActive.run();
            try (var session = client.startSession(com.mongodb.ClientSessionOptions.builder().snapshot(true).build())) {
                var audited = auditedSnapshot(session, null);
                var binding = audited.map(AuditedBinding::binding).or(() -> load(session).map(Loaded::binding));
                return binding.map(StorageBinding::defaultSourceId);
            }
        }));
    }

    /** Display intent validation retains the complete binding audit in the caller's CONFIG snapshot. */
    Optional<CachePreparation> cachePreparationForDisplay(ClientSession session) {
        if (MongoReadBudget.supportsSnapshotReads(client)) {
            var audited = auditedSnapshot(session, null);
            if (audited.isPresent()) return Optional.of(audited.orElseThrow().preparation());
        }
        return cachePreparationForTransaction(session);
    }

    private Optional<AuditedBinding> auditedSnapshot(ClientSession session, MongoReadBudget budget) {
        return auditedSnapshot(session, budget, false).map(AuditedSnapshot::audited);
    }

    private record AuditedSnapshot(AuditedBinding audited, Document setup, Document stored, Document version) {
        @Override public String toString() { return "AuditedSnapshot[redacted]"; }
    }

    private Optional<AuditedSnapshot> auditedSnapshot(ClientSession session, MongoReadBudget budget, boolean status) {
        var stages = MongoStartConfigRead.root();
        stages.add(new Document(PROJECT_STAGE, new Document(IDENTITY_SLOT, MongoStartConfigRead.boundedValue())));
        appendAuditedStages(stages, status);
        var row = MongoStartConfigRead.snapshot(budget == null ? database : budget.database(database), session, stages);
        return decodeAuditedSnapshot(session, budget, row, status);
    }

    private void appendAuditedStages(List<Document> stages, boolean status) {
        stages.add(MongoStartConfigRead.boundedLookup(SystemCollections.STORAGE_SETUP, SETUP_SLOT, SINGLETON_ID));
        stages.add(MongoStartConfigRead.boundedLookup(SystemCollections.STORAGE_BINDING, BINDING_SLOT, SINGLETON_ID));
        stages.add(MongoStartConfigRead.boundedSingleton(SystemCollections.STORAGE_RECOVERY, RECOVERY_SLOT));
        stages.add(auditedLookup(SystemCollections.SOURCES, "source",
                new Document("$arrayElemAt", List.of("$binding.value.defaultSourceId", 0))));
        stages.add(auditedLookup(SystemCollections.PDK_NOTE_SCOPES, "global",
                new Document(BINDING_VERSION, "$identity.bindingVersion").append(NAMESPACE_FIELD, GLOBAL_NOTE_NAMESPACE)));
        for (var table : otherResources) stages.add(MongoBindingReadFacts.occupancy(table));
        if (status) stages.add(MongoStartConfigRead.boundedLookup(SystemCollections.CONFIGURATION_VERSION,
                "version", ConfigurationVersion.ID));
    }

    private Optional<AuditedSnapshot> decodeAuditedSnapshot(
            ClientSession session, MongoReadBudget budget, Document row, boolean status) {
        if (row == null || !(row.get(IDENTITY_SLOT) instanceof Document cluster)) return Optional.empty();
        var stage = MongoStartConfigRead.boundedRow(row, SETUP_SLOT, SINGLETON_ID);
        var stored = MongoStartConfigRead.boundedRow(row, BINDING_SLOT, SINGLETON_ID);
        var recovery = MongoStartConfigRead.boundedRow(row, RECOVERY_SLOT, SINGLETON_ID);
        if (stage == null || stored == null || recovery == null
                || !(stored.get(DEFAULT_SOURCE_ID_FIELD) instanceof String sourceId)
                || !(cluster.get(BINDING_VERSION) instanceof Long version)) return Optional.empty();
        var noteId = new Document(BINDING_VERSION, version).append(NAMESPACE_FIELD, GLOBAL_NOTE_NAMESPACE);
        var source = MongoStartConfigRead.boundedRow(row, "source", sourceId);
        var global = MongoStartConfigRead.boundedRow(row, "global", noteId);
        if (source == null || global == null) return Optional.empty();
        var versionRow = status ? MongoStartConfigRead.boundedRow(row, "version", ConfigurationVersion.ID) : null;
        if (status && versionRow == null) return Optional.empty();
        boolean collision = auditedCollision(session, budget, row, sourceId);
        var audited = auditedObservationFacts(cluster, stage, stored, recovery, source, global, collision);
        return Optional.of(new AuditedSnapshot(audited, stage, stored, versionRow));
    }

    record ConnectorRows(Document intent, Document mapping, Document authority) {
        @Override public String toString() { return "ConnectorRows[redacted]"; }
    }

    Optional<ConnectorRows> currentConnectorRows(ClientSession session, String pipelineId) {
        if (!MongoReadBudget.supportsSnapshotReads(client) || pipelineId.length() > 4096) return Optional.empty();
        var stages = new java.util.ArrayList<Document>();
        stages.add(new Document(MATCH_STAGE, new Document("_id", pipelineId)));
        stages.add(new Document(PROJECT_STAGE, new Document(INTENT_SLOT, MongoStartConfigRead.boundedValue())));
        stages.add(MongoStartConfigRead.boundedSingleton(SystemCollections.CONFIG_CLUSTER_IDENTITY, CONNECTOR_IDENTITY_SLOT));
        stages.add(new Document("$set", new Document(IDENTITY_SLOT,
                new Document("$arrayElemAt", List.of("$connectorIdentity.value", 0)))));
        appendAuditedStages(stages, false);
        stages.add(MongoStartConfigRead.boundedLookup(SystemCollections.OPERATOR_GENERATIONS, MAPPING_SLOT, pipelineId));
        var row = SystemCollections.PIPELINE_INTENTS.on(database).aggregate(session, stages).first();
        if (row == null) return Optional.of(new ConnectorRows(null, null, null));
        if (!(row.get(INTENT_SLOT) instanceof Document intent) || !pipelineId.equals(intent.get("_id"))
                || MongoStartConfigRead.boundedRow(row, CONNECTOR_IDENTITY_SLOT, SINGLETON_ID) == null) return Optional.empty();
        return Optional.of(new ConnectorRows(intent, MongoStartConfigRead.boundedRow(row, MAPPING_SLOT, pipelineId), row));
    }

    Optional<CachePreparation> preparationForConnectorRows(ClientSession session, ConnectorRows rows) {
        return decodeAuditedSnapshot(session, null, rows.authority(), false).map(value -> value.audited().preparation());
    }

    private boolean auditedCollision(ClientSession session, MongoReadBudget budget, Document row, String sourceId) {
        // Populated collections evaluate the original predicate under their own historical collation.
        boolean collision = false;
        for (var table : otherResources) {
            var probe = budget == null ? table
                    : table.withTimeout(budget.operationMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
            if (!row.getList(table.getNamespace().getCollectionName(), Document.class).isEmpty()
                    && probe.find(session, new Document("_id", sourceId)).projection(new Document("_id", 1)).first() != null) {
                collision = true;
                break;
            }
        }
        return collision;
    }

    private static Document auditedLookup(SystemCollections collection, String field, Object idExpression) {
        return new Document(LOOKUP_STAGE, new Document("from", collection.collectionName()).append("as", field)
                .append("let", new Document("id", idExpression))
                .append(PIPELINE_SLOT, List.of(new Document(MATCH_STAGE, new Document("$expr",
                        new Document("$eq", List.of("$_id", "$$id")))), new Document(LIMIT_STAGE, 2),
                        new Document(PROJECT_STAGE, new Document("value", MongoStartConfigRead.boundedValue())))));
    }

    private void requireAuthenticationPublished(ClientSession session, CachePreparation original) {
        var loaded = load(session).orElseThrow(MongoStorageBindingStore::refused);
        var current = loaded.recovery().authentication();
        if (current.pending() || !current.preparation().equals(original)) throw refused();
    }

    private record RequestAuthenticationObservation(StorageSetupScope setup, boolean recoveryPending) {}

    /** One snapshot command for request authority; returns whether durable recovery work is present. */
    boolean requireRequestAuthenticationPublished(CachePreparation original, MongoReadBudget budget) {
        return requestAuthenticationObservation(original, budget)
                .map(RequestAuthenticationObservation::recoveryPending)
                .orElse(true);
    }

    Optional<StorageSetupScope> requestAuthenticationSetup(CachePreparation original, MongoReadBudget budget) {
        return requestAuthenticationObservation(original, budget).map(RequestAuthenticationObservation::setup);
    }

    private Optional<RequestAuthenticationObservation> requestAuthenticationObservation(
            CachePreparation original, MongoReadBudget budget) {
        if (client.getClusterDescription().getServerDescriptions().stream().anyMatch(server -> server.getMaxWireVersion() < 13)) {
            requireAuthenticationPublished(original, budget);
            return Optional.empty();
        }
        return StoreIo.call(() -> {
            requireActive.run(); budget.requireRemaining();
            var selected = budget.database(database).withReadConcern(ReadConcern.SNAPSHOT);
            var pipeline = List.of(new Document("$match", new Document("_id", SINGLETON_ID)),
                    new Document("$project", new Document("clusterId", 1).append("layoutId", 1).append(BINDING_VERSION, 1)),
                    authorityLookup(SystemCollections.STORAGE_BINDING, "binding", new Document("_id", 1)
                            .append("clusterId", 1).append("layoutId", 1).append(BINDING_VERSION, 1)
                            .append("installationId", 1).append("operationId", 1).append("generation", 1)
                            .append("mode", 1).append("defaultSourceId", 1)),
                    authorityLookup(SystemCollections.STORAGE_SETUP, "setup", null),
                    authorityLookup(SystemCollections.STORAGE_RECOVERY, "recovery", null));
            Document row = SystemCollections.CONFIG_CLUSTER_IDENTITY.on(selected).aggregate(pipeline).first();
            var observation = decodeRequestAuthenticationObservation(row, original);
            budget.requireRemaining(); requireActive.run();
            return Optional.of(observation);
        });
    }

    private static RequestAuthenticationObservation decodeRequestAuthenticationObservation(Document row, CachePreparation original) {
        if (row == null || !SINGLETON_ID.equals(row.get("_id"))) throw refused();
        requireClusterIdentity(row);
        var expected = original.authScope();
        if (!expected.clusterId().equals(row.get(CLUSTER_ID_FIELD))
                || !Long.valueOf(expected.bindingVersion()).equals(row.get(BINDING_VERSION))) throw refused();
        Document bound = authorityDocument(row, BINDING_SLOT);
        Document stage = authorityDocument(row, SETUP_SLOT);
        StorageSetupScope currentSetup;
        boolean recoveryPending;
        try {
            if (!expected.clusterId().equals(bound.get(CLUSTER_ID_FIELD))
                    || !MongoConfigurationDomain.LAYOUT.equals(bound.get(LAYOUT_ID_FIELD))
                    || !Long.valueOf(expected.bindingVersion()).equals(bound.get(BINDING_VERSION))
                    || !expected.mode().name().equals(bound.get("mode"))) throw refused();
            var owner = new StorageSetupScope(expected.clusterId(), bound.getString(INSTALLATION_ID_FIELD),
                    bound.getString(OPERATION_ID_FIELD), bound.getLong(GENERATION_FIELD));
            long generation = requireSetupIdentity(stage, expected.clusterId());
            requireBoundSetup(stage, owner, expected.bindingVersion(), StorageBinding.defaultSourceId(expected.mode()), generation);
            currentSetup = new StorageSetupScope(expected.clusterId(), stage.getString(INSTALLATION_ID_FIELD),
                    stage.getString(OPERATION_ID_FIELD), generation);
            if (!StorageBinding.defaultSourceId(expected.mode()).equals(bound.get(DEFAULT_SOURCE_ID_FIELD))) throw refused();
            Document recovery = authorityDocument(row, RECOVERY_SLOT);
            var current = MongoStorageRecoveryStore.read(recovery, owner,
                    expected.mode(), expected.bindingVersion(), () -> stage).authentication();
            if (current.pending() || !current.preparation().equals(original)) throw refused();
            recoveryPending = !MongoStorageRecoveryStore.idleCompletionRecord(recovery, original);
        } catch (NullPointerException | IllegalArgumentException | ClassCastException malformed) { throw unreadable(); }
        return new RequestAuthenticationObservation(currentSetup, recoveryPending);
    }

    StorageBinding observationBinding(CacheBusinessScope expected, Document bound, Document stage, Document recovery) {
        try {
            long version = expected.bindingVersion();
            String cluster = expected.clusterId();
            if (!cluster.equals(bound.get("clusterId")) || !MongoConfigurationDomain.LAYOUT.equals(bound.get("layoutId"))
                    || !Long.valueOf(version).equals(bound.get(BINDING_VERSION))) throw refused();
            var owner = new StorageSetupScope(cluster, bound.getString("installationId"),
                    bound.getString("operationId"), bound.getLong("generation"));
            var mode = StorageBinding.Mode.valueOf(bound.getString("mode"));
            String defaultId = StorageBinding.defaultSourceId(mode);
            requireBoundSetup(stage, owner, version, defaultId, requireSetupIdentity(stage, cluster));
            if (!defaultId.equals(bound.get("defaultSourceId"))
                    || !MongoStorageRecoveryStore.read(recovery, owner, mode, version, () -> stage)
                            .preparation().businessScope().equals(expected)) throw refused();
            String json = ciphers.current().decrypt(bindingContext(cluster), "cache-binding", bound.getString("cache"));
            String hash = fingerprint(mode, json, bound.getString("sourceHash"));
            if (!hash.equals(bound.get("candidateHash")) || !hash.equals(stage.get("candidateHash"))) throw refused();
            return new StorageBinding(owner, mode, version, defaultId, decodeConnection(json));
        } catch (IllegalArgumentException | NullPointerException | ClassCastException malformed) { throw unreadable(); }
    }

    private static Document authorityLookup(SystemCollections table, String field, Document projection) {
        var stages = new java.util.ArrayList<Document>(); stages.add(new Document("$limit", 2));
        if (projection != null) stages.add(new Document("$project", projection));
        return new Document("$lookup", new Document("from", table.collectionName()).append("pipeline", stages).append("as", field));
    }

    private static Document authorityDocument(Document row, String field) {
        var values = row.getList(field, Document.class);
        if (values == null || values.size() != 1 || !SINGLETON_ID.equals(values.getFirst().get("_id"))) throw unreadable();
        return values.getFirst();
    }
    private StorageBinding requireAuthenticationRecoveryConfiguration(ClientSession session) {
        var bound = load(session).orElseThrow(MongoStorageBindingStore::refused).binding();
        var stage = setup.find(session, new Document("_id", SINGLETON_ID)).first();
        if (stage == null || !("COMPLETE".equals(stage.get("phase"))
                || bound.mode() == StorageBinding.Mode.CLOUD && "STORAGE_BOUND".equals(stage.get("phase")))) throw refused();
        var account = new MongoFirstAdminStore(client, database, this).load(session);
        if (bound.mode() == StorageBinding.Mode.OP && (account.isEmpty()
                || account.orElseThrow().phase() != io.tapstate.spi.store.FirstAdminStore.Phase.COMPLETE)) throw refused();
        return bound;
    }

    @Override public StorageBinding commit(StorageSetupScope expected, StorageBinding.Mode mode,
            StorageBinding.Connection cache, SourceResource defaultSource) {
        return commitWithFirstCache(expected, mode, cache, defaultSource).binding();
    }

    @Override public io.tapstate.spi.store.StorageBindingCommit commitWithFirstCache(StorageSetupScope expected, StorageBinding.Mode mode,
            StorageBinding.Connection cache, SourceResource defaultSource) {
        return commitCandidate(expected, mode, cache, defaultSource, () -> {}, true);
    }

    @Override public io.tapstate.spi.store.StorageBindingCommit commitWithFirstCache(StorageSetupScope expected, StorageBinding.Mode mode,
            StorageBinding.Connection cache, SourceResource defaultSource, Runnable requireCommit) {
        return commitCandidate(expected, mode, cache, defaultSource, Objects.requireNonNull(requireCommit, "requireCommit"), false);
    }

    private io.tapstate.spi.store.StorageBindingCommit commitCandidate(StorageSetupScope expected, StorageBinding.Mode mode,
            StorageBinding.Connection cache, SourceResource defaultSource, Runnable requireCommit, boolean checkAfterCommit) {
        Objects.requireNonNull(expected, "expected");
        Objects.requireNonNull(mode, "mode");
        Objects.requireNonNull(cache, "cache");
        Objects.requireNonNull(defaultSource, "defaultSource");
        // Capture the nested connector config once, before a retry can invoke external code again.
        SourceResource captured = (SourceResource) new DslParser().parse(new CanonicalWriter().write(defaultSource));
        if (!captured.id().equals(StorageBinding.defaultSourceId(mode)) || captured.mode() != null
                || captured.tables() != null || captured.srs() != null || captured.execution() != null) throw refused();
        String cacheJson = encodeConnection(cache);
        String candidateHash = fingerprint(mode, cacheJson, CanonicalHash.of(captured));
        String incarnation = java.util.UUID.randomUUID().toString();
        return StoreIo.call(() -> {
            requireActive.run();
            verifyIndex();
            Committed result = transaction(session -> {
                Optional<Loaded> previous = load(session);
                if (previous.isPresent()) {
                    Loaded loaded = previous.get();
                    StorageSetupScope original = loaded.binding().setup();
                    Document stage = setup.find(session, new Document("_id", SINGLETON_ID)).first();
                    if (!expected.clusterId().equals(original.clusterId())
                            || !expected.installationId().equals(original.installationId())
                            || !expected.operationId().equals(original.operationId()) || mode != loaded.binding().mode()
                            || !candidateHash.equals(loaded.candidateHash())) throw refused();
                    requireSetup(stage, expected, stage.getString("phase"));
                    return new Committed(loaded.binding(), loaded.cachePreparation(), false);
                }
                Document state = setup.find(session, new Document("_id", SINGLETON_ID)).first();
                requireSetup(state, expected, MongoConfigurationBootstrap.PREPARED);
                Document cluster = identity.find(session, new Document("_id", SINGLETON_ID)).first();
                if (!expected.clusterId().equals(cluster.get("clusterId"))) throw refused();
                if (sources.find(session, new Document("_id", captured.id())).first() != null
                        || hasOtherResource(session, captured.id())
                        || sources.find(session, new Document("systemRole", DEFAULT_ROLE)).first() != null) throw refused();
                new MongoPipelineStateMappings(client, database).requireNoRetainedIdentity(session, captured.id());
                ConfigurationVersion.advance(session, versions, client);
                SourceConfigCipher cipher = cipherForWrite(session);
                StorageBinding binding = new StorageBinding(expected, mode, 1L, captured.id(), cache);
                var sourceState = MongoSourceIdentitySchema.read(session, database, cipher.activeKeyId());
                Document encodedSource = MongoSourceIdentity.decorate(sourceState, null, captured,
                        codec.encode(captured, session), cipher);
                sources.insertOne(session, encodedSource.append("systemRole", DEFAULT_ROLE));
                bindings.insertOne(session, new Document("_id", SINGLETON_ID)
                        .append("clusterId", expected.clusterId()).append("layoutId", MongoConfigurationDomain.LAYOUT)
                        .append(BINDING_VERSION, 1L).append("mode", mode.name())
                        .append("installationId", expected.installationId()).append("operationId", expected.operationId())
                        .append("generation", expected.generation()).append("defaultSourceId", captured.id())
                        .append("sourceHash", CanonicalHash.of(captured)).append("candidateHash", candidateHash)
                        .append("cache", cipher.encrypt(bindingContext(expected.clusterId()), "cache-binding", cacheJson)));
                if (identity.updateOne(session, new Document("_id", SINGLETON_ID).append(BINDING_VERSION, 0L),
                        new Document("$set", new Document(BINDING_VERSION, 1L))).getMatchedCount() != 1) throw refused();
                if (setup.updateOne(session, setupFilter(expected, MongoConfigurationBootstrap.PREPARED),
                        new Document("$set", new Document("phase", BOUND).append(BINDING_VERSION, 1L)
                                .append("defaultSourceId", captured.id()).append("candidateHash", candidateHash)))
                        .getMatchedCount() != 1) throw refused();
                // Binding owns this Cluster-wide scope; pipeline teardown never initializes or clears it.
                noteScopes.insertOne(session, new Document("_id", new Document(BINDING_VERSION, 1L)
                        .append("namespace", "pdk.global-state")).append("ownerKind", "GLOBAL")
                        .append("ownerId", expected.clusterId()).append("generation", 1L).append("writeFence", 0L)
                        .append("outgoingCarries", 0L).append("incomingCarries", 0L).append("originGeneration", 0L));
                MongoStorageRecoveryStore.allocate(session, database, binding, incarnation);
                return new Committed(binding, MongoStorageRecoveryStore.load(session, database, binding), true);
            }, requireCommit);
            if (checkAfterCommit) requireActive.run();
            return new io.tapstate.spi.store.StorageBindingCommit(result.binding(), result.preparation(), result.won()
                    ? Optional.of(new Creation(result.preparation(), targetFingerprint(cache),
                            () -> { requireActive.run(); requireOriginalInitialPreparation(result.preparation()); }, requireActive)) : Optional.empty());
        });
    }

    /** Publishing a separate recovery intent retires the original initial-creation invocation. */
    void requireOriginalInitialPreparation(CachePreparation expected) {
        StoreIo.run(() -> transaction(session -> {
            requireOriginalInitialPreparation(session, expected);
            return null;
        }));
    }

    void requireOriginalInitialPreparation(ClientSession session, CachePreparation expected) {
        var current = load(session).orElseThrow(MongoStorageBindingStore::refused);
        if (!current.cachePreparation().equals(expected)) throw refused();
        var row = SystemCollections.STORAGE_RECOVERY.on(database).find(session, new Document("_id", SINGLETON_ID)).first();
        if (row == null || MongoStorageRecoveryCommands.pending(row).isPresent()
                || MongoClusterHistoryResetControl.activePlan(row).isPresent()) throw refused();
    }

    @Override public StorageBinding complete(StorageSetupScope expected) {
        Objects.requireNonNull(expected, "expected");
        return StoreIo.call(() -> {
            verifyIndex();
            return transaction(session -> {
                StorageBinding bound = load(session).orElseThrow(MongoStorageBindingStore::refused).binding();
                Document state = setup.find(session, new Document("_id", SINGLETON_ID)).first();
                if ("COMPLETE".equals(state.get("phase"))) {
                    requireSetup(state, expected, "COMPLETE");
                    new MongoFirstAdminStore(client, database, this).load(session);
                    return bound;
                }
                requireSetup(state, expected, BOUND);
                ConfigurationVersion.advance(session, versions, client);
                MongoFirstAdminStore.preparePending(session, database, expected, bound.bindingVersion(), bound.mode());
                if (setup.updateOne(session, setupFilter(expected, BOUND),
                        new Document("$set", new Document("phase", "COMPLETE"))).getMatchedCount() != 1) throw refused();
                return bound;
            });
        });
    }

    /** Same-client configuration consumers reuse the original transaction's authoritative scope. */
    Optional<CachePreparation> cachePreparationForTransaction(ClientSession session) {
        return load(session).map(Loaded::cachePreparation);
    }

    /** Rechecks the durable scope of a previously admitted runtime without reopening its connection. */
    Optional<CachePreparation> admittedCachePreparation(ClientSession session) {
        if (!MongoBindingReadFacts.supported(client)) return cachePreparationForTransaction(session);
        return readAdmittedCachePreparation(session, () -> admittedFacts(session, false).preparation());
    }

    /** Checks the admitted binding and recovery record without a storage audit. */
    Optional<CachePreparation> snapshotCachePreparation(ClientSession session) {
        if (!MongoBindingReadFacts.supported(client)) return readSnapshotCachePreparation(session);
        return readAdmittedCachePreparation(session, () -> readSnapshotCachePreparation(session));
    }

    private Optional<CachePreparation> readSnapshotCachePreparation(ClientSession session) {
        var key = new Document("_id", SINGLETON_ID);
        var cluster = identity.find(session, key).first();
        var state = setup.find(session, key).first();
        var stored = bindings.find(session, key).projection(new Document("cache", 0)).first();
        return admittedFacts(cluster, state, stored, null,
                (owner, mode, version, stage) -> MongoStorageRecoveryStore.read(session, database, owner, mode, version, stage)
                        .preparation()).preparation();
    }

    private Optional<CachePreparation> readAdmittedCachePreparation(ClientSession session,
            java.util.function.Supplier<Optional<CachePreparation>> fallback) {
        var stages = MongoStartConfigRead.root();
        stages.add(new Document("$project", new Document("root", MongoStartConfigRead.boundedValue())));
        appendAdmittedPreparation(stages);
        var row = identity.aggregate(session, stages).first();
        var bound = MongoStartConfigRead.boundedRow(row, "binding", SINGLETON_ID);
        var stage = MongoStartConfigRead.boundedRow(row, "setup", SINGLETON_ID);
        var recovery = MongoStartConfigRead.boundedRow(row, "recovery", SINGLETON_ID);
        if (row != null && row.get("root") instanceof Document root && SINGLETON_ID.equals(root.get("_id"))
                && bound != null && stage != null && recovery != null)
            return admittedObservationFacts(root, stage, bound, null, recovery).preparation();
        return fallback.get();
    }

    static void appendAdmittedPreparation(List<Document> stages) {
        var bindingFields = new Document("clusterId", 1).append("layoutId", 1).append(BINDING_VERSION, 1)
                .append("installationId", 1).append("operationId", 1).append("generation", 1)
                .append("mode", 1).append("defaultSourceId", 1).append("candidateHash", 1);
        stages.add(new Document("$lookup", new Document("from", SystemCollections.STORAGE_BINDING.collectionName())
                .append("as", "binding").append("pipeline", List.of(new Document("$match", new Document("_id", SINGLETON_ID)),
                        new Document("$limit", 2), new Document("$project", bindingFields),
                        new Document("$project", new Document("value", MongoStartConfigRead.boundedValue()))))));
        stages.add(MongoStartConfigRead.boundedLookup(SystemCollections.STORAGE_SETUP, "setup", SINGLETON_ID));
        stages.add(MongoStartConfigRead.boundedSingleton(SystemCollections.STORAGE_RECOVERY, "recovery"));
    }

    record AdmittedFacts(Optional<CachePreparation> preparation, Document version) {}

    AdmittedFacts admittedFacts(ClientSession session, boolean readVersion) {
        if (!MongoBindingReadFacts.supported(client)) return new AdmittedFacts(cachePreparationForTransaction(session), null);
        var stored = bindings.find(session, new Document("_id", SINGLETON_ID))
                .projection(new Document("cache", 0)).first();
        var facts = MongoBindingReadFacts.read(session, null, identity, setup, noteScopes, List.of(), readVersion ? versions : null);
        return admittedFacts(facts.identity(), facts.setup(), stored, facts.version(),
                (owner, mode, version, stage) -> MongoStorageRecoveryStore.read(session, database, owner, mode, version, stage).preparation());
    }

    private final MongoStructureProof actuationStructures = new MongoStructureProof();

    boolean supportsActuationBatch() {
        if (!MongoReadBudget.supportsSnapshotReads(client)) return false;
        try {
            return actuationStructures.permits(MongoStructureProof.Kind.OBSERVATION, () ->
                    MongoCacheMetadataStructure.simpleCollations(database, List.of(
                            SystemCollections.PIPELINE_INTENTS, SystemCollections.OPERATOR_GENERATIONS, SystemCollections.PIPELINES,
                            SystemCollections.CONFIG_CLUSTER_IDENTITY, SystemCollections.STORAGE_SETUP, SystemCollections.STORAGE_BINDING,
                            SystemCollections.STORAGE_RECOVERY, SystemCollections.CONFIGURATION_VERSION)));
        } catch (MongoCommandException failure) {
            if (failure.getErrorCode() != 13) throw failure;
            // Reading CONFIG collections can still succeed when the collation audit is unauthorized.
            return false;
        }
    }

    AdmittedFacts admittedObservationFacts(Document cluster, Document state, Document stored, Document version, Document recovery) {
        return admittedFacts(cluster, state, stored, version, (owner, mode, binding, stage) ->
                MongoStorageRecoveryStore.read(recovery, owner, mode, binding, () -> stage).preparation());
    }

    private interface RecoveryRead {
        CachePreparation read(StorageSetupScope owner, StorageBinding.Mode mode, long version, Document stage);
    }

    private AdmittedFacts admittedFacts(Document cluster, Document state, Document stored, Document configuration, RecoveryRead recovery) {
        requireClusterIdentity(cluster);
        String clusterId = cluster.getString("clusterId");
        long version = cluster.getLong(BINDING_VERSION);
        if (version == 0) return new AdmittedFacts(Optional.empty(), null);
        long generation = requireSetupIdentity(state, clusterId);
        try {
            if (stored == null || !clusterId.equals(stored.get("clusterId"))
                    || !MongoConfigurationDomain.LAYOUT.equals(stored.get("layoutId"))
                    || !Long.valueOf(version).equals(stored.get(BINDING_VERSION))) throw unreadable();
            var owner = new StorageSetupScope(clusterId, stored.getString("installationId"),
                    stored.getString("operationId"), stored.getLong("generation"));
            var mode = StorageBinding.Mode.valueOf(stored.getString("mode"));
            String defaultId = stored.getString("defaultSourceId");
            requireBoundSetup(state, owner, version, defaultId, generation);
            if (!StorageBinding.defaultSourceId(mode).equals(defaultId)
                    || !(stored.get("candidateHash") instanceof String candidate)
                    || !candidate.equals(state.get("candidateHash"))) throw unreadable();
            return new AdmittedFacts(Optional.of(recovery.read(owner, mode, version, state)), configuration);
        } catch (IllegalArgumentException | ClassCastException | NullPointerException invalid) {
            throw unreadable();
        }
    }

    record AlertHostFacts(Document setup,StorageBinding binding,Document schema,Document version,Document key,
            Boolean deliveryIntentsEmpty) { }
    AlertHostFacts admittedAlertHost(ClientSession session) {
        return admittedAlertHost(session, false);
    }
    // Alert observations check live cluster, setup, binding, and recovery facts. Their callers validate the
    // alert schema, version, and key. Full storage admission and alert writes audit the default source and
    // global note scope independently.
    AlertHostFacts admittedAlertHost(ClientSession session, boolean includeDelivery) {
        return admittedAlertHost(session, includeDelivery, null);
    }

    AlertHostFacts admittedAlertHost(ClientSession session, boolean includeDelivery, MongoReadBudget budget) {
        return admittedAlertHost(session, includeDelivery, budget, null);
    }

    AlertHostFacts admittedAlertHost(ClientSession session, boolean includeDelivery, MongoReadBudget budget, String comment) {
        if(!MongoBindingReadFacts.supported(client))return null;
        var facts=MongoBindingReadFacts.alertHost(session,database,includeDelivery,budget,comment);var cluster=facts.identity();
        requireClusterIdentity(cluster);long version=cluster.getLong(BINDING_VERSION);
        // An unbound installation retains its full original admission checks.
        if(version==0)return null;
        long generation=requireSetupIdentity(facts.setup(),cluster.getString("clusterId"));
        var bound = decodeBound(facts.binding(), cluster.getString("clusterId"), version, facts.setup(), generation);
        if (facts.recovery() == null) MongoStorageRecoveryStore.read(session, budget == null ? database : budget.database(database), bound, facts.setup());
        else MongoStorageRecoveryStore.read(facts.recovery(), bound.setup(), bound.mode(), version, facts::setup);
        return new AlertHostFacts(facts.setup(), bound, facts.schema(), facts.version(), facts.key(), facts.deliveryIntentsEmpty());
    }

    boolean belongsTo(MongoClient expectedClient, String expectedDatabase) {
        return client == expectedClient && database.getName().equals(expectedDatabase);
    }

    MongoConfigurationArtifactStore configurationArtifacts() {
        return new MongoConfigurationArtifactStore(client, database, ciphers);
    }

    Optional<StorageBinding> loadForTransaction(ClientSession session) {
        return load(session).map(Loaded::binding);
    }

    private Optional<Loaded> load(ClientSession session) {
        return read(session).loaded();
    }

    boolean supportsAlertWriteFacts() { return MongoBindingReadFacts.supported(client); }

    TransactionFacts readForTransaction(ClientSession session) {
        return read(session);
    }

    record StatusFacts(TransactionFacts facts, long revision) {
        @Override public String toString() { return "StatusFacts[redacted]"; }
    }

    StatusFacts readStatusForStorageLifecycle(ClientSession session) {
        verifyIndex();
        if (MongoReadBudget.supportsSnapshotReads(client)) {
            var captured = auditedSnapshot(session, null, true);
            if (captured.isPresent()) {
                var snapshot = captured.orElseThrow();
                return new StatusFacts(lifecycleFacts(snapshot), ConfigurationVersion.revision(snapshot.version()));
            }
        }
        return new StatusFacts(read(session), ConfigurationVersion.read(session, versions));
    }

    TransactionFacts readForStorageNavigation(ClientSession session) {
        verifyIndex();
        if (MongoReadBudget.supportsSnapshotReads(client)) {
            var captured = auditedSnapshot(session, null, false);
            if (captured.isPresent()) return lifecycleFacts(captured.orElseThrow());
        }
        return read(session);
    }

    TransactionFacts readForStorageLifecycle(ClientSession session) {
        verifyIndex();
        return read(session);
    }

    private static TransactionFacts lifecycleFacts(AuditedSnapshot snapshot) {
        var audited = snapshot.audited();
        var loaded = new Loaded(audited.binding(), snapshot.stored().getString("candidateHash"),
                audited.recovery(), audited.defaultSource());
        return new TransactionFacts(Optional.of(loaded), snapshot.setup());
    }

    TransactionFacts readForStorageLifecycle(ClientSession session, MongoReadBudget budget) {
        verifyIndex(sources.withTimeout(budget.operationMillis(), java.util.concurrent.TimeUnit.MILLISECONDS));
        return read(session);
    }

    private TransactionFacts read(ClientSession session) {
        boolean batched = MongoBindingReadFacts.supported(client);
        Document stored = batched ? bindings.find(session, new Document("_id", SINGLETON_ID)).first() : null;
        var facts = batched ? MongoBindingReadFacts.read(session, stored, identity, setup, noteScopes, otherResources) : null;
        Document cluster = batched ? facts.identity() : identity.find(session, new Document("_id", SINGLETON_ID)).first();
        requireClusterIdentity(cluster);
        String clusterId = cluster.getString("clusterId");
        Long version = cluster.getLong(BINDING_VERSION);
        if (!batched) stored = bindings.find(session, new Document("_id", SINGLETON_ID)).first();
        Document state = batched ? facts.setup() : setup.find(session, new Document("_id", SINGLETON_ID)).first();
        long currentGeneration = requireSetupIdentity(state, clusterId);
        if (version == 0) {
            requireUnbound(session, stored, state);
            return new TransactionFacts(Optional.empty(), state);
        }
        return readBound(session, stored, facts, clusterId, version, state, currentGeneration);
    }

    private static void requireClusterIdentity(Document cluster) {
        if (cluster == null || !(cluster.get("clusterId") instanceof String clusterId) || clusterId.isBlank()
                || !MongoConfigurationDomain.LAYOUT.equals(cluster.get("layoutId"))
                || !(cluster.get(BINDING_VERSION) instanceof Long version) || version < 0 || version > 1) throw unreadable();
    }

    private static long requireSetupIdentity(Document state, String clusterId) {
        if (state == null || !clusterId.equals(state.get("clusterId"))
                || !(state.get("installationId") instanceof String installationId) || installationId.isBlank()
                || !(state.get("operationId") instanceof String operationId) || operationId.isBlank()
                || !(state.get("generation") instanceof Long currentGeneration) || currentGeneration < 1) throw unreadable();
        return currentGeneration;
    }

    private void requireUnbound(ClientSession session, Document stored, Document state) {
        if (!MongoConfigurationBootstrap.PREPARED.equals(state.get("phase"))
                || (state.containsKey(BINDING_VERSION) && !Long.valueOf(0).equals(state.get(BINDING_VERSION)))
                || state.containsKey("defaultSourceId") || state.containsKey("candidateHash")) throw unreadable();
        if (stored != null || sources.find(session, new Document("systemRole", DEFAULT_ROLE)).first() != null) throw unreadable();
        MongoStorageRecoveryStore.requireAbsent(session, database);
    }

    /** Decodes a full binding audit with facts already read in the original CONFIG snapshot. */
    CachePreparation auditedObservationBinding(Document cluster, Document stage, Document stored, Document recovery,
            Document source, Document global, boolean conflictingResource) {
        return auditedObservationFacts(cluster,stage,stored,recovery,source,global,conflictingResource).preparation();
    }

    record AuditedBinding(StorageBinding binding, MongoStorageRecoveryStore.Stored recovery, SourceResource defaultSource) {
        CachePreparation preparation() { return recovery.preparation(); }
        @Override public String toString() { return "AuditedBinding[redacted]"; }
    }
    AuditedBinding auditedObservationFacts(Document cluster,Document stage,Document stored,Document recovery,
            Document source,Document global,boolean conflictingResource) {
        requireClusterIdentity(cluster);
        String clusterId = cluster.getString("clusterId");
        long version = cluster.getLong(BINDING_VERSION);
        long generation = requireSetupIdentity(stage, clusterId);
        var binding = decodeBound(stored, clusterId, version, stage, generation);
        var defaultSource = requireDefaultSource(stored, source, conflictingResource);
        requireGlobalScope(global, clusterId);
        if (recovery == null) throw unreadable();
        return new AuditedBinding(binding,
                MongoStorageRecoveryStore.read(recovery, binding.setup(), binding.mode(), version, () -> stage), defaultSource);
    }

    private TransactionFacts readBound(ClientSession session, Document stored, MongoBindingReadFacts.Facts facts,
            String clusterId, Long version, Document state, long currentGeneration) {
        return readBound(session,stored,facts,clusterId,version,state,currentGeneration,true);
    }
    private TransactionFacts readBound(ClientSession session,Document stored,MongoBindingReadFacts.Facts facts,
            String clusterId,Long version,Document state,long currentGeneration,boolean audit) {
        var binding = decodeBound(stored, clusterId, version, state, currentGeneration);
        SourceResource defaultSource = null;
        if (audit) {
            String defaultId = binding.defaultSourceId();
            var source = sources.find(session, new Document("_id", defaultId)).first();
            defaultSource = requireDefaultSource(stored, source, facts == null ? hasOtherResource(session, defaultId) : facts.conflictingResource());
            var global = facts == null ? noteScopes.find(session, new Document("_id", new Document(BINDING_VERSION, version)
                    .append("namespace", "pdk.global-state"))).first() : facts.global();
            requireGlobalScope(global, clusterId);
        }
        return new TransactionFacts(Optional.of(new Loaded(binding, stored.getString("candidateHash"),
                MongoStorageRecoveryStore.read(session, database, binding, state), defaultSource)), state);
    }

    private SourceResource requireDefaultSource(Document stored, Document source, boolean conflictingResource) {
        if (source == null || !DEFAULT_ROLE.equals(source.get(SYSTEM_ROLE_FIELD)) || conflictingResource) throw unreadable();
        var decoded = codec.decode(source);
        if (!(decoded instanceof SourceResource resource)
                || !CanonicalHash.of(resource).equals(stored.get(SOURCE_HASH_FIELD))) throw unreadable();
        return resource;
    }

    private StorageBinding decodeBound(Document stored, String clusterId, Long version, Document state, long currentGeneration) {
        try {
            if (stored == null || !clusterId.equals(stored.get("clusterId"))
                    || !MongoConfigurationDomain.LAYOUT.equals(stored.get("layoutId"))
                    || !version.equals(stored.get(BINDING_VERSION))) throw unreadable();
            var scope = new StorageSetupScope(clusterId, stored.getString("installationId"),
                    stored.getString("operationId"), stored.getLong("generation"));
            var mode = StorageBinding.Mode.valueOf(stored.getString("mode"));
            String defaultId = stored.getString("defaultSourceId");
            requireBoundSetup(state, scope, version, defaultId, currentGeneration);
            String cacheJson = ciphers.current().decrypt(bindingContext(clusterId), "cache-binding", stored.getString("cache"));
            var cache = decodeConnection(cacheJson);
            String candidate = fingerprint(mode, cacheJson, stored.getString("sourceHash"));
            if (!candidate.equals(stored.get("candidateHash")) || !candidate.equals(state.get("candidateHash"))) throw unreadable();
            return new StorageBinding(scope, mode, version, defaultId, cache);
        } catch (NullPointerException | IllegalArgumentException | ClassCastException invalid) {
            // Stored or decrypted values may contain credentials. Do not attach parser input or causes.
            throw unreadable();
        }
    }

    private static void requireBoundSetup(Document state, StorageSetupScope scope, Long version,
            String defaultId, long currentGeneration) {
        if (currentGeneration < scope.generation() || !(BOUND.equals(state.get("phase")) || "COMPLETE".equals(state.get("phase")))
                || !version.equals(state.get(BINDING_VERSION))
                || !defaultId.equals(state.get("defaultSourceId"))) throw unreadable();
        // A later purpose may advance capability generation; installation and original operation remain fixed.
        if (!scope.clusterId().equals(state.get("clusterId"))
                || !scope.installationId().equals(state.get("installationId"))
                || !scope.operationId().equals(state.get("operationId"))) throw unreadable();
    }

    private static void requireGlobalScope(Document global, String clusterId) {
        if (global == null || !"GLOBAL".equals(global.get("ownerKind")) || !clusterId.equals(global.get("ownerId"))
                || !(global.get("generation") instanceof Long generation) || generation < 1
                || !(global.get("writeFence") instanceof Long writeFence) || writeFence < 0 || writeFence == Long.MAX_VALUE
                || !Long.valueOf(0).equals(global.get("outgoingCarries"))
                || !Long.valueOf(0).equals(global.get("incomingCarries"))
                || !Long.valueOf(0).equals(global.get("originGeneration"))) throw unreadable();
    }

    private SourceConfigCipher cipherForWrite(ClientSession session) {
        SourceConfigCipher cipher = ciphers.currentForWrite();
        if (ciphers.requiresWriteFence() && !ciphers.fenceWrite(new SourceConfigWriteScope(session), cipher.activeKeyId())) {
            throw new TapstateException(StoreError.SOURCE_CONFIG_KEYRING_INVALID, Map.of(), null);
        }
        return cipher;
    }

    private <T> T transaction(Function<ClientSession, T> body) {
        return transaction(body, () -> {});
    }

    private <T> T transaction(Function<ClientSession, T> body, Runnable requireCommit) {
        try (ClientSession session = client.startSession()) {
            return session.withTransaction(() -> {
                MongoStructureFailureScope.beginCallback();
                requireActive.run();
                requireCommit.run();
                T result = body.apply(session);
                requireCommit.run();
                requireActive.run();
                return result;
            }, TRANSACTION);
        }
    }

    private static void requireSetup(Document state, StorageSetupScope scope, String phase) {
        if (state == null || !scope.clusterId().equals(state.get("clusterId"))
                || !scope.installationId().equals(state.get("installationId"))
                || !scope.operationId().equals(state.get("operationId"))
                || !Long.valueOf(scope.generation()).equals(state.get("generation"))
                || !phase.equals(state.get("phase"))) throw refused();
    }

    private static Document setupFilter(StorageSetupScope scope, String phase) {
        return new Document("_id", SINGLETON_ID).append("clusterId", scope.clusterId())
                .append("installationId", scope.installationId()).append("operationId", scope.operationId())
                .append("generation", scope.generation()).append("phase", phase);
    }

    private static String bindingContext(String clusterId) { return JsonWriter.write(List.of(clusterId, 1L)); }
    private static String encodeConnection(StorageBinding.Connection cache) {
        return JsonWriter.write(new Document("kind", cache.kind().name()).append("uri", cache.uri())
                .append("database", cache.database()).append("caPem", cache.caPem()));
    }
    private static StorageBinding.Connection decodeConnection(String json) {
        Map<?, ?> tree = (Map<?, ?>) JsonReader.parse(json);
        return new StorageBinding.Connection(StorageBinding.Connection.Kind.valueOf((String) tree.get("kind")),
                (String) tree.get("uri"), (String) tree.get("database"), (String) tree.get("caPem"));
    }
    private static String fingerprint(StorageBinding.Mode mode, String cacheJson, String sourceHash) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(JsonWriter.write(List.of(mode.name(), cacheJson, sourceHash)).getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
    }
    private static MongoCollection<Document> durable(MongoCollection<Document> collection) {
        return collection.withReadConcern(ReadConcern.MAJORITY).withWriteConcern(WriteConcern.MAJORITY.withJournal(true));
    }
    private static TapstateException refused() {
        return new TapstateException(StoreError.INITIALIZATION_REFUSED, Map.of(), null);
    }
    private static TapstateException unreadable() {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "storage-binding", "field", "binding"), null);
    }
    static String targetFingerprint(StorageBinding.Connection target) {
        return fingerprint(StorageBinding.Mode.OP, encodeConnection(target), "cache-target");
    }

    static io.tapstate.spi.store.FirstCacheCreation consumeFirst(io.tapstate.spi.store.FirstCacheCreation invocation, String targetFingerprint) {
        if (!(invocation instanceof Creation creation)) throw refused();
        creation.consume();
        if (!creation.targetFingerprint.equals(targetFingerprint)) throw refused();
        return creation;
    }

    /** Only the pure operation lifetime is safe inside the original CACHE transaction. */
    static void requireFirstLocal(io.tapstate.spi.store.FirstCacheCreation invocation) {
        if (!(invocation instanceof Creation creation)) throw refused();
        creation.localActive.run();
    }

    private record Committed(StorageBinding binding, CachePreparation preparation, boolean won) {}
    private static final class Creation implements io.tapstate.spi.store.FirstCacheCreation {
        private final CachePreparation preparation;
        private final String targetFingerprint;
        private final Runnable originalActive;
        private final Runnable localActive;
        private final java.util.concurrent.atomic.AtomicBoolean consumed = new java.util.concurrent.atomic.AtomicBoolean();
        private Creation(CachePreparation preparation, String targetFingerprint, Runnable originalActive, Runnable localActive) {
            this.preparation = preparation; this.targetFingerprint = targetFingerprint; this.originalActive = originalActive;
            this.localActive = localActive;
        }
        @Override public CachePreparation preparation() { return preparation; }
        @Override public void consume() {
            if (!consumed.compareAndSet(false, true)) throw refused();
            originalActive.run();
        }
        @Override public void requireActive() { originalActive.run(); }
        @Override public String toString() { return "FirstCacheCreation[redacted]"; }
    }

    record TransactionFacts(Optional<Loaded> loaded, Document setup) {}
    record Loaded(StorageBinding binding, String candidateHash, MongoStorageRecoveryStore.Stored recovery, SourceResource defaultSource) {
        CachePreparation cachePreparation() { return recovery.preparation(); }
        @Override public String toString() { return "LoadedStorageBinding[redacted]"; }
    }
}
