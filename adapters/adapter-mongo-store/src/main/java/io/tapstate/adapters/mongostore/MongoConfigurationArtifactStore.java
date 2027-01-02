package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.ReplaceOptions;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslError;
import io.tapstate.core.dsl.ReferenceGraph;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.PipelineConnectorNodes;
import io.tapstate.spi.store.RequiredNoteOwner;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.spi.store.ArtifactBatchWrite;
import io.tapstate.spi.store.ArtifactMutation;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.ArtifactWrite;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.PipelinePreparation;
import io.tapstate.spi.store.PipelineStateMapping;
import io.tapstate.spi.store.StoredArtifactRecord;
import org.bson.Document;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Configuration resources in separate collections for each authoring kind. Every mutation writes the same
 * configuration revision inside its transaction, including mutations that only read another resource
 * as a precondition. This serializes cross-collection identity and dependency decisions without a
 * separate id directory or a cross-client transaction.
 *
 * <p>The configuration bootstrap must have installed the revision singleton before exposing this
 * store. A missing or malformed singleton is corruption, not permission to initialize an empty store.
 * All five authoring kinds share one identity and revision transaction domain.
 */
public final class MongoConfigurationArtifactStore implements ArtifactStore {
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder()
            .readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY.withJournal(true))
            .build();
    private static final int INVENTORY_ID_BATCH_SIZE = 64;
    private static final int INVENTORY_ID_BATCH_BYTES = 16 * 1024;
    private static final int INVENTORY_INLINE_ROWS = 16;

    private static final String MATCHED_IDS = "matches";
    private static final String CONDITIONAL = "$cond";
    private static final String SOURCE_KIND = "source";
    private static final String PIPELINE_SLOT = "pipeline";
    private static final String PROJECT_STAGE = "$project";
    private static final String LOOKUP_STAGE = "$lookup";
    private static final String VALUE_FIELD = "value";
    private static final String LIMIT_STAGE = "$limit";
    private static final String MATCH_STAGE = "$match";
    private static final String IDENTITY_FIELD = "identity";

    private final MongoClient client;
    private final MongoDatabase database;
    private final SourceConfigCipherProvider ciphers;
    private static final CanonicalWriter WRITER = new CanonicalWriter();
    private static final String SYSTEM_ROLE = "systemRole";
    private final Map<String, MongoCollection<Document>> collections;
    private final MongoCollection<Document> versions;
    private final EncryptedArtifactCodec codec;
    private final MongoPipelineStateMappings stateMappings;
    private final MongoStorageBindingStore bindings;
    private final MongoRequiredNoteStore notes;
    private final MongoCollection<Document> identity;
    private final MongoCollection<Document> mappings;

    public MongoConfigurationArtifactStore(MongoClient client, MongoDatabase database, SourceConfigCipher cipher) {
        this(client, database, SourceConfigCipherProvider.fixed(Objects.requireNonNull(cipher, "cipher")));
    }

    MongoConfigurationArtifactStore(MongoClient client, MongoDatabase database, SourceConfigCipherProvider ciphers) {
        this.client = Objects.requireNonNull(client, "client");
        this.database = Objects.requireNonNull(database, "database");
        this.ciphers = Objects.requireNonNull(ciphers, "ciphers");
        Map<String, MongoCollection<Document>> tables = new LinkedHashMap<>();
        tables.put(SOURCE_KIND, durable(SystemCollections.SOURCES.on(database)));
        tables.put("pipeline", durable(SystemCollections.PIPELINES.on(database)));
        tables.put("transform", durable(SystemCollections.TRANSFORM_DEFINITIONS.on(database)));
        tables.put("view", durable(SystemCollections.VIEW_DEFINITIONS.on(database)));
        tables.put("serve", durable(SystemCollections.SERVE_DEFINITIONS.on(database)));
        this.collections = Collections.unmodifiableMap(tables);
        this.versions = durable(SystemCollections.CONFIGURATION_VERSION.on(database));
        this.codec = new EncryptedArtifactCodec(Objects.requireNonNull(ciphers, "ciphers"));
        this.stateMappings = new MongoPipelineStateMappings(client, database);
        this.bindings=new MongoStorageBindingStore(client,database,ciphers);
        this.notes = new MongoRequiredNoteStore(client, database, ciphers);
        this.identity = durable(SystemCollections.CONFIG_CLUSTER_IDENTITY.on(database));
        this.mappings = durable(SystemCollections.OPERATOR_GENERATIONS.on(database));
    }

    @Override public Optional<String> managedDefaultSourceId() {
        return bindings.managedDefaultSourceId();
    }

    List<String> artifactIdCollections() {
        return collections.values().stream().map(collection -> collection.getNamespace().getCollectionName()).toList();
    }

    private static MongoCollection<Document> durable(MongoCollection<Document> collection) {
        return collection.withReadConcern(ReadConcern.MAJORITY)
                .withWriteConcern(WriteConcern.MAJORITY.withJournal(true));
    }

    @Override
    public ArtifactMutation create(Resource artifact) {
        ArtifactBatchWrite outcome = writeAll(List.of(ArtifactWrite.createOnly(artifact)));
        return outcome.appliedSuccessfully() ? ArtifactMutation.CREATED : outcome.refusal();
    }

    @Override
    public ArtifactMutation replace(String id, String expectedContentHash, Resource replacement) {
        Objects.requireNonNull(id, "id");
        if (!id.equals(replacement.id())) throw new IllegalArgumentException("replacement id must equal artifact id");
        ArtifactBatchWrite outcome = writeAll(List.of(ArtifactWrite.replaceOnly(replacement, expectedContentHash)));
        return outcome.appliedSuccessfully() ? ArtifactMutation.REPLACED : outcome.refusal();
    }

    @Override
    public ArtifactMutation delete(String id, String expectedContentHash) {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(expectedContentHash, "expectedContentHash");
        return transaction(session -> {
            Document stored = find(session, id);
            if (stored == null) throw new Refused(id, ArtifactMutation.NOT_FOUND);
            if (!expectedContentHash.equals(stored.getString("contentHash"))) {
                throw new Refused(id, ArtifactMutation.VERSION_CONFLICT);
            }
            requireUnmanaged(stored);
            if (SOURCE_KIND.equals(stored.get("kind"))) requireSourceRemoval(session, stored, id);
            requireClearingInputsUnchanged(session, List.of(), Set.of(id));
            requireRebuildDependenciesUnchanged(session, Set.of(id), "pipeline".equals(stored.get("kind")));
            if ("pipeline".equals(stored.getString("kind"))) stateMappings.refuseRemoval(session, id);
            else stateMappings.requireNoRetainedIdentity(session, id);
            collection(stored.getString("kind")).deleteOne(session, new Document("_id", id));
            return ArtifactMutation.DELETED;
        }, refused -> refused.outcome);
    }

    // A cross-kind replacement removes the Source just as an explicit delete does.
    private void requireSourceRemoval(ClientSession session, Document stored, String id) {
        String keyId = ciphers.currentForWrite().activeKeyId();
        MongoSourceIdentity.requireWritable(MongoSourceIdentitySchema.read(session, database, keyId), stored, id);
        MongoSrsReplicaSettingsStore.refuseSourceShutdown(session, database, id);
        refuseLiveSharedReaders(session, id);
        if (ciphers.requiresWriteFence() && !ciphers.fenceWrite(new SourceConfigWriteScope(session), keyId)) {
            throw new TapstateException(StoreError.SOURCE_CONFIG_KEYRING_NOT_READY, Map.of(), null);
        }
    }

    /** Only the validated original lifecycle transaction may remove a Pipeline whose notes are retired. */
    void deleteRetiredPipeline(ClientSession session,String id,String expectedHash) {
        var stored=find(session,id);
        if(stored==null || !"pipeline".equals(stored.get("kind")) || !expectedHash.equals(stored.get("contentHash")))throw MongoPipelineRetirementFacts.fenced();
        requireUnmanaged(stored);
        var recovery = SystemCollections.STORAGE_RECOVERY.on(database).find(session, new Document("_id", "cluster")).first();
        requireHistoryResetDependenciesUnchanged(recovery, Set.of(id), true);
        if(collection("pipeline").deleteOne(session,new Document("_id",id).append("contentHash",expectedHash)).getDeletedCount()!=1)throw MongoPipelineRetirementFacts.fenced();
    }

    @Override
    public ArtifactBatchWrite writeAll(List<ArtifactWrite> writes) {
        List<ArtifactWrite> requested = List.copyOf(writes);
        if (requested.isEmpty()) return ArtifactBatchWrite.applied();
        requested.forEach(write -> collection(write.resource().kind()));
        return transaction(session -> {
            writeAllInTransaction(session, requested);
            return ArtifactBatchWrite.applied();
        }, refused -> ArtifactBatchWrite.refused(refused.id, refused.outcome));
    }

    /** The caller owns the configuration revision and transaction; a refusal must abort the entire callback. */
    void writeAllInTransaction(ClientSession session, List<ArtifactWrite> requested) {
        requested.forEach(write -> collection(write.resource().kind()));
        // Evaluate all dependencies against one snapshot before applying any sibling write.
        for (ArtifactWrite write : requested) requireReadVersions(session, write.readPreconditions());
        requireClearingInputsUnchanged(session, requested, Set.of());
        requireRebuildDependenciesUnchanged(session,
                requested.stream().map(write -> write.resource().id()).collect(java.util.stream.Collectors.toSet()),
                requested.stream().anyMatch(write -> write.resource() instanceof PipelineResource));
        Map<String, Set<PipelineConnectorNodes.Identity>> before = privateNodes(session);
        for (ArtifactWrite write : requested) write(session, write);
        reservePrivateScopes(session, before, requested);
    }

    private void requireReadVersions(ClientSession session, Map<String, String> expected) {
        if (expected.isEmpty()) return;
        // A shared Serve can fence many Pipelines. Read only the version headers, once per
        // collection and page. Ambiguous collation or cross-kind matches need the point checks.
        var ids = List.copyOf(expected.keySet());
        for (int at = 0; at < ids.size(); at += INVENTORY_ID_BATCH_SIZE) {
            var page = ids.subList(at, Math.min(at + INVENTORY_ID_BATCH_SIZE, ids.size()));
            var rows = page.size() > 1 && page.stream().mapToLong(id -> 3L * id.length()).sum() <= INVENTORY_ID_BATCH_BYTES
                    ? exactNamedRows(session, Set.copyOf(page), false, kind -> versionHeader())
                    : Optional.<Map<String, Document>>empty();
            for (String id : page) {
                Document observed = rows.isPresent() ? rows.get().get(id) : find(session, id);
                if (observed == null || !expected.get(id).equals(observed.getString("contentHash"))) {
                    throw new Refused(id, ArtifactMutation.VERSION_CONFLICT);
                }
            }
        }
    }

    private static Document versionHeader() {
        return new Document("_id", "$_id").append("kind", "$kind").append("contentHash", "$contentHash");
    }

    /** Draft publication changes one Pipeline and therefore only that Pipeline's private identities. */
    long publishPipelineInTransaction(ClientSession session, PipelineResource pipeline, String expectedHash,
            Map<String, String> dependencies) {
        ConfigurationVersion.advanceForPublication(session, versions, client);
        var snapshot = new LinkedHashMap<String, Optional<Document>>();
        var ids = new java.util.LinkedHashSet<>(dependencies.keySet());
        ids.add(pipeline.id());
        if (ids.size() <= 128) publicationRows(session, ids, false, pipeline.id()).ifPresent(found ->
                ids.forEach(id -> snapshot.put(id, Optional.ofNullable(found.get(id)))));
        java.util.function.Function<String, Document> captured = id -> snapshot.computeIfAbsent(id,
                key -> Optional.ofNullable(find(session, key))).orElse(null);
        Document observed = captured.apply(pipeline.id());
        Resource existing = observed == null ? null : decode(observed);
        if (existing != null && !(existing instanceof PipelineResource)
                || !Objects.equals(expectedHash, existing == null ? null : CanonicalHash.of(existing)))
            throw new Refused(pipeline.id(), ArtifactMutation.VERSION_CONFLICT);

        for (var expected : dependencies.entrySet()) {
            Document row = captured.apply(expected.getKey());
            if (row == null || !expected.getValue().equals(row.getString("contentHash")))
                throw new Refused(expected.getKey(), ArtifactMutation.VERSION_CONFLICT);
        }
        ArtifactWrite write = expectedHash == null ? ArtifactWrite.createOnly(pipeline)
                : ArtifactWrite.replaceOnly(pipeline, expectedHash);
        requireClearingInputsUnchanged(session, List.of(write), Set.of());
        requireRebuildDependenciesUnchanged(session, Set.of(pipeline.id()), true);
        Set<PipelineConnectorNodes.Identity> before = existing instanceof PipelineResource old
                ? privateNodes(old, captured) : Set.of();
        var after = privateNodes(pipeline, captured);
        Document operator = write(session, write, observed);
        return reservePublishedScopes(session, pipeline.id(), before, after, operator);
    }

    private long reservePublishedScopes(ClientSession session, String pipeline,
            Set<PipelineConnectorNodes.Identity> prior, Set<PipelineConnectorNodes.Identity> current, Document operator) {
        // Artifact write already validated or created this mapping in this same transaction.
        long generation = MongoPipelineStateMappings.decode(pipeline, Objects.requireNonNull(operator)).stateGeneration();
        if (prior.isEmpty() && current.isEmpty()) return generation;
        var cluster = identity.find(session, new Document("_id", "cluster")).first();
        if (cluster == null || !MongoConfigurationDomain.LAYOUT.equals(cluster.get("layoutId"))
                || !(cluster.get("bindingVersion") instanceof Long binding) || binding < 1
                || !(cluster.get("clusterId") instanceof String clusterId) || clusterId.isBlank())
            throw new TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, Map.of(), null);
        var global = new RequiredNoteOwner(binding, "pdk.global-state", RequiredNoteOwner.Kind.GLOBAL, clusterId, 0);
        var known = prior.stream().map(node -> RequiredNoteOwner.forNode(binding, node.node(), node.purpose(), generation)).toList();
        var added = current.stream().filter(node -> !prior.contains(node))
                .map(node -> RequiredNoteOwner.forNode(binding, node.node(), node.purpose(), generation)).toList();
        notes.reservePublication(session, cluster, operator, global, known, added);
        return generation;
    }

    boolean belongsTo(MongoClient expected,String database) {
        return client == expected && versions.getNamespace().getDatabaseName().equals(database);
    }
    MongoRequiredNoteStore configurationNotes(){return notes;}

    Optional<Resource> getInTransaction(ClientSession session, String id) {
        return Optional.ofNullable(find(session, id)).map(this::decode);
    }

    /** Reads one pipeline and checks sibling artifact collections for cross-kind ID collisions in one snapshot query. */
    Optional<Resource> getPipelineInTransaction(ClientSession session, String id) {
        return getPipelineInTransaction(session, id, null);
    }

    Optional<Resource> getPipelineInTransaction(ClientSession session, String id, Document preloadedPipeline) {
        return Optional.ofNullable(findForRead(session, id, preloadedPipeline)).map(this::decode);
    }

    /** Materialize Pipeline and physical Source definitions under their published identities in one transaction. */
    Map<String, Resource> startupDefinitions(ClientSession session, String pipelineId) {
        if (!MongoReadBudget.supportsSnapshotReads(client)) return Map.of();
        var pipelineRow = collections.get("pipeline").find(session, new Document("_id", pipelineId)).first();
        if (pipelineRow == null || !pipelineId.equals(pipelineRow.get("_id"))) return Map.of();
        var decoded = decode(pipelineRow);
        if (!(decoded instanceof PipelineResource pipeline)) return Map.of();
        var ids = new java.util.LinkedHashSet<>(pipeline.sourceIds());
        ids.add(pipelineId);
        // Check all resource kinds together, including aliases and collisions, before reusing the bodies.
        if (ids.size() > 16) return Map.of();
        var keys = List.copyOf(ids);
        var stages = MongoStartConfigRead.root();
        MongoStartConfigRead.addArtifacts(stages, keys);
        var rows = MongoStartConfigRead.artifacts(MongoStartConfigRead.snapshot(database, session, stages), keys);
        if (rows.isEmpty() || rows.orElseThrow().size() != keys.size()) return Map.of();
        var result = new LinkedHashMap<String, Resource>();
        for (var row : rows.orElseThrow()) {
            var resource = pipelineId.equals(row.get("_id")) ? pipeline : decode(row);
            result.put(resource.id(), resource);
        }
        return result;
    }

    Map<String, Resource> preparationInputsInTransaction(ClientSession session, Set<String> ids) {
        var rows = ids.size() <= 128 ? publicationRows(session, ids, false, null) : Optional.<Map<String, Document>>empty();
        var result = new LinkedHashMap<String, Resource>();
        if (rows.isPresent()) {
            rows.orElseThrow().forEach((id, row) -> result.put(id, decode(row)));
        } else {
            for (String id : ids) getInTransaction(session, id).ifPresent(resource -> result.put(id, resource));
        }
        return result;
    }

    record Version(String kind, String hash) {}

    /** Probe total stored bytes before materializing any selected resource body or decrypted secret. */
    Optional<Map<String, String>> validationInputsInTransaction(ClientSession session, Map<String, String> expected) {
        if (expected.isEmpty() || expected.size() > 1024) throw unreadable("validation", "dependency-count");
        var requested = List.copyOf(expected.keySet());
        var headers = new LinkedHashMap<String, String>();
        long storedBytes = 0;
        var proof = validationInputRows(session, requested, true);
        for (String kind : collections.keySet()) {
            for (Document header : proof.getList(kind, Document.class)) {
                if (!(header.get("_id") instanceof String id) || !expected.containsKey(id)
                        || !kind.equals(header.get("kind")) || !(header.get("hash") instanceof String hash)
                        || !hash.matches("[a-f0-9]{64}")) throw unreadable("validation", "dependency-version");
                if (headers.putIfAbsent(id, hash) != null) throw unreadable(id, "cross-kind-identity");
                if (!(header.get("bytes") instanceof Integer bytes) || bytes < 0) throw unreadable("validation", "input-size");
                storedBytes += bytes;
            }
        }
        if (!headers.equals(expected)) return Optional.empty();
        if (storedBytes > io.tapstate.spi.store.ValidationTaskStore.Inputs.MAX_STORED_BYTES) throw validationInputLimit();

        var bodies = validationInputRows(session, requested, false);
        var result = new LinkedHashMap<String, String>();
        long characters = 0;
        for (String kind : collections.keySet()) {
            for (Document body : bodies.getList(kind, Document.class)) {
                requireKind(body, kind);
                var resource = decode(body);
                var canonical = WRITER.write(resource);
                characters += canonical.length();
                if (characters > io.tapstate.spi.store.ValidationTaskStore.Inputs.MAX_CANONICAL_CHARACTERS) throw validationInputLimit();
                if (result.putIfAbsent(resource.id(), canonical) != null || !CanonicalHash.of(resource).equals(expected.get(resource.id())))
                    throw unreadable("validation", "input-version");
            }
        }
        if (!result.keySet().equals(expected.keySet())) throw unreadable("validation", "input-snapshot");
        return Optional.of(Map.copyOf(result));
    }

    private Document validationInputRows(ClientSession session, List<String> requested, boolean headersOnly) {
        var stages = new ArrayList<Document>();
        stages.add(new Document("$match", new Document("_id", ConfigurationVersion.ID)));
        var selected = new Document("_id", 0);
        for (var entry : collections.entrySet()) {
            var pipeline = new ArrayList<Document>();
            pipeline.add(new Document("$match", new Document("_id", new Document("$in", requested))));
            if (headersOnly) {
                pipeline.add(new Document("$project", new Document("kind", new Document(CONDITIONAL,
                        List.of(new Document("$eq", List.of("$kind", entry.getKey())), entry.getKey(), "")))
                        .append("hash", new Document(CONDITIONAL, List.of(
                                new Document("$eq", List.of(new Document("$type", "$contentHash"), "string")),
                                new Document("$substrCP", List.of("$contentHash", 0, 65)), "")))
                        .append("bytes", new Document("$bsonSize", "$$ROOT"))));
            }
            stages.add(new Document("$lookup", new Document("from", entry.getValue().getNamespace().getCollectionName())
                    .append("pipeline", pipeline).append("as", entry.getKey())));
            selected.put(entry.getKey(), 1);
        }
        stages.add(new Document("$project", selected));
        var rows = versions.aggregate(session, stages).first();
        if (rows == null) throw unreadable("validation", "input-snapshot");
        return rows;
    }
    /** Includes all bodies already retained by lazy discovery before decoding the next one. */
    private void requireValidationInputSize(ClientSession session,java.util.Collection<String> ids){
        var requested = List.copyOf(ids); long stored = 0;
        for (var collection : collections.values()) {
            var size = collection.aggregate(session, List.of(new Document("$match", new Document("_id", new Document("$in", requested))),
                    new Document("$group", new Document("_id", null).append("bytes", new Document("$sum", new Document("$bsonSize", "$$ROOT")))))).first();
            if (size != null) {
                var number = size.get("bytes"); long bytes;
                if (number instanceof Integer value) bytes = value; else if (number instanceof Long value) bytes = value; else throw unreadable("validation", "input-size");
                if (bytes < 0 || bytes > io.tapstate.spi.store.ValidationTaskStore.Inputs.MAX_STORED_BYTES - stored) throw validationInputLimit();
                stored += bytes;
            }
        }
    }

    io.tapstate.spi.store.ValidationTaskStore.DeclarationInputs validationDeclarationsInTransaction(ClientSession session,
            io.tapstate.spi.store.ValidationTaskStore.Selection selection,long configurationRevision,java.util.UUID parentGeneration){
        var hashes=new LinkedHashMap<String,String>();var canonical=new LinkedHashMap<String,String>();
        var known=new LinkedHashMap<String,Resource>();var parser=new io.tapstate.core.dsl.DslParser();
        var snapshot=new java.util.AbstractMap<String,Resource>(){
            private long characters;
            @Override public Resource get(Object key){
                if(!(key instanceof String id))return null;
                if(known.containsKey(id))return known.get(id);
                if(hashes.size()==1024)throw validationInputLimit();
                var header=versionsInTransaction(session,List.of(id)).get(id);if(header==null)return null;
                hashes.put(id,header.hash());requireValidationInputSize(session,hashes.keySet());
                var body=validationInputsInTransaction(session,Map.of(id,header.hash())).orElseThrow(()->unreadable("validation","input-snapshot")).get(id);
                characters+=body.length();if(characters>io.tapstate.spi.store.ValidationTaskStore.Inputs.MAX_CANONICAL_CHARACTERS)throw validationInputLimit();
                var resource=parser.parse(body);known.put(id,resource);canonical.put(id,body);return resource;
            }
            @Override public Set<Map.Entry<String,Resource>> entrySet(){throw new UnsupportedOperationException("selected discovery uses named lookup only");}
        };
        var resource=snapshot.get(selection.pipelineId());
        if(!(resource instanceof PipelineResource pipeline))throw new TapstateException(io.tapstate.core.validation.ValidationError.INVALID_CONTRACT,
                Map.of("field","selection.pipeline"),null);
        var required=new java.util.LinkedHashSet<String>();required.add(pipeline.id());long traversal=0;
        var defaults=io.tapstate.core.dsl.ValidationDeclarations.Limits.defaults();
        String managedSource=null;
        for(var output:selection.outputIds()){
            long remaining=8L*1024*1024-traversal;if(remaining<=0)throw validationInputLimit();
            var inspection=io.tapstate.core.dsl.ValidationDeclarations.inspect(pipeline,snapshot,
                    io.tapstate.core.dsl.ValidationDeclarations.selectedOutput(pipeline,snapshot,output),
                    new io.tapstate.core.dsl.ValidationDeclarations.Limits(defaults.nodes(),defaults.references(),defaults.routes(),defaults.depth(),Math.min(defaults.metadataBytes(),remaining)));
            traversal+=inspection.accountedMetadataBytes();required.addAll(inspection.requiredResourceIds());
            if(inspection.output().kind()==io.tapstate.core.dsl.ValidationDeclarations.OutputKind.VIEW){
                managedSource=bindings.loadForTransaction(session).orElseThrow(MongoValidationPreparations::fenced).defaultSourceId();
                if(!(snapshot.get(managedSource) instanceof SourceResource))throw unreadable("validation","view-store");
                required.add(managedSource);
            }
        }
        hashes.keySet().retainAll(required);canonical.keySet().retainAll(required);
        return new io.tapstate.spi.store.ValidationTaskStore.DeclarationInputs(selection,configurationRevision,hashes,canonical,parentGeneration,managedSource);
    }

    private static TapstateException validationInputLimit() {
        return new TapstateException(io.tapstate.core.validation.ValidationError.VALUE_LIMIT_EXCEEDED, Map.of("limit", "validation.configurationInputs"), null);
    }

    /** Header-only version checks in the caller's actual CONFIG transaction; no secret or body materialization. */
    Map<String, Version> versionsInTransaction(ClientSession session, java.util.Collection<String> ids) {
        if (ids.isEmpty() || ids.size() > 1024) throw unreadable("validation", "dependency-count");
        var result = new LinkedHashMap<String, Version>(); var requested = List.copyOf(ids);
        for (var entry : collections.entrySet()) {
            try (var rows = entry.getValue().find(session, new Document("_id", new Document("$in", requested)))
                    .projection(new Document("_id", 1).append("kind", 1).append("contentHash", 1)).batchSize(128).iterator()) {
                while (rows.hasNext()) {
                    var row = rows.next();
                    if (!(row.get("_id") instanceof String id) || !entry.getKey().equals(row.get("kind"))
                            || !(row.get("contentHash") instanceof String hash) || !hash.matches("[a-f0-9]{64}")) throw unreadable("validation", "dependency-version");
                    if (result.putIfAbsent(id, new Version(entry.getKey(), hash)) != null) throw unreadable(id, "cross-kind-identity");
                }
            }
        }
        return Map.copyOf(result);
    }

    /** Proves the declared dependencies before a clearing Stop starts protecting them. */
    void requireClearingDependencies(ClientSession session, Document pipeline) {
        requireKind(pipeline, "pipeline");
        var pending = new ArrayDeque<Resource>();
        var checked = new HashSet<ReferenceGraph.Edge>();
        pending.add(decode(pipeline));
        while (!pending.isEmpty()) {
            Resource parent = pending.remove();
            for (var edge : ReferenceGraph.declaredReferences(parent)) {
                if (!checked.add(edge)) continue;
                Document row = find(session, edge.id(), Set.of(edge.kind()));
                if (row == null || !edge.id().equals(row.getString("_id"))) {
                    throw new TapstateException(DslError.MISSING_REFERENCE,
                            Map.of("ref", edge.id(), "path", parent.id() + "." + edge.kind()), null);
                }
                pending.add(decode(row));
            }
        }
    }

    /** The caller has already advanced the CONFIG version in this transaction. */
    private void requireClearingInputsUnchanged(ClientSession session, List<ArtifactWrite> writes, Set<String> removals) {
        if (writes.isEmpty() && removals.isEmpty()) return;
        var clearing = SystemCollections.PIPELINE_INTENTS.on(database)
                .find(session, new Document("purgeState", true).append("deleted", false)).into(new ArrayList<>());
        if (clearing.isEmpty()) return;
        var cache = bindings.cachePreparationForTransaction(session).orElse(null);
        if (cache == null) return;
        String cluster = cache.businessScope().clusterId();
        var intentStore = new MongoPipelineIntentStore(client, database, cluster, bindings);
        var pending = intentStore.decodeClearingForAuthoring(session, cache, clearing);

        Map<String, List<Resource>> replacements = new LinkedHashMap<>();
        for (var write : writes) {
            Resource resource = write.resource();
            replacements.computeIfAbsent(resource.id(), ignored -> new ArrayList<>()).add(resource);
        }
        Map<String, Optional<Document>> known = new HashMap<>();
        for (var intent : pending) {
            requireClearingIntentUnchanged(session, intent, cluster, replacements, removals, known);
        }
    }

    private void requireClearingIntentUnchanged(ClientSession session, PipelineIntentSnapshot intent, String cluster,
            Map<String, List<Resource>> replacements, Set<String> removals, Map<String, Optional<Document>> known) {
        var desired = intent.desired();
        if (desired.targetState() != PipelineState.STOPPED
                && !(desired.targetState() == PipelineState.RUNNING && desired.reassemble())) return;
        String pipelineId = intent.scope().pipelineId();
        var row = mappings.find(session, new Document("_id", pipelineId)).first();
        var mapping = MongoPipelineStateMappings.decode(pipelineId, row);
        var preparation = MongoPipelinePreparationFacts.decode(pipelineId, row, cluster);
        boolean sameGeneration = mapping.stateGeneration() == intent.scope().stateGeneration();
        if (sameGeneration && preparation.phase() != PipelinePreparation.Phase.COMPLETE) return;
        boolean activePrepared = mapping.phase() == PipelineStateMapping.Phase.ACTIVE && sameGeneration
                && intent.scope().equals(preparation.scope());

        Document stored = known.computeIfAbsent(pipelineId, id -> Optional.ofNullable(find(session, id)))
                .orElseThrow(() -> unreadable(pipelineId, "references"));
        if (!(decode(stored) instanceof PipelineResource root)) throw unreadable(pipelineId, "references");
        if (removals.contains(pipelineId)) throw clearingInputConflict(pipelineId, pipelineId);

        String pinnedHash = desired.revision();
        String currentHash = stored.getString("contentHash");
        boolean drifted = activePrepared && !pinnedHash.equals(currentHash);
        requireClearingRootUnchanged(pipelineId, pinnedHash, currentHash, drifted,
                replacements.getOrDefault(pipelineId, List.of()));
        // The drifted definition cannot identify the accepted dependency closure.
        if (!drifted) requireClearingClosurePreserved(session, root, activePrepared, replacements, removals, known);
    }

    private static void requireClearingRootUnchanged(String pipelineId, String pinnedHash, String currentHash,
            boolean drifted, List<Resource> proposed) {
        if (proposed.stream().noneMatch(candidate -> !CanonicalHash.of(candidate).equals(currentHash))) return;
        if (drifted && proposed.stream().allMatch(candidate -> candidate instanceof PipelineResource
                && pinnedHash.equals(CanonicalHash.of(candidate)))) {
            throw new TapstateException(IoError.PIPELINE_CLEAR_UNPROVEN, Map.of("pipeline", pipelineId), null);
        }
        throw clearingInputConflict(pipelineId, pipelineId);
    }

    private void requireClearingClosurePreserved(ClientSession session, Resource root, boolean allowDependencyRepair,
            Map<String, List<Resource>> replacements, Set<String> removals, Map<String, Optional<Document>> known) {
        var queue = new ArrayDeque<Resource>();
        var visited = new HashSet<String>();
        queue.add(root);
        while (!queue.isEmpty()) {
            Resource parent = queue.remove();
            if (!visited.add(parent.id())) continue;
            for (var edge : ReferenceGraph.declaredReferences(parent)) {
                String id = edge.id();
                if (removals.contains(id)) throw clearingInputConflict(root.id(), id);
                var stored = known.computeIfAbsent(id, key -> Optional.ofNullable(find(session, key))).orElse(null);
                var dependency = clearingDependencyAfterWrite(root.id(), edge, stored,
                        replacements.getOrDefault(id, List.of()), allowDependencyRepair);
                if (dependency != null) queue.add(dependency);
            }
        }
    }

    private Resource clearingDependencyAfterWrite(String pipelineId, ReferenceGraph.Edge edge, Document stored,
            List<Resource> proposed, boolean allowDependencyRepair) {
        String storedHash = stored == null ? null : stored.getString("contentHash");
        boolean changed = proposed.stream().anyMatch(candidate -> !CanonicalHash.of(candidate).equals(storedHash));
        if (stored != null && edge.kind().equals(stored.getString("kind"))) {
            if (changed) throw clearingInputConflict(pipelineId, edge.id());
            return decode(stored);
        }
        if (!changed) return null;

        // An older version could accept a clear with an unresolved dependency.
        if (!allowDependencyRepair) throw clearingInputConflict(pipelineId, edge.id());
        var repair = proposed.getFirst();
        String repairHash = CanonicalHash.of(repair);
        if (!edge.kind().equals(repair.kind())
                || proposed.stream().anyMatch(candidate -> !repairHash.equals(CanonicalHash.of(candidate)))) {
            throw clearingInputConflict(pipelineId, edge.id());
        }
        return repair;
    }

    private static TapstateException clearingInputConflict(String pipelineId, String artifactId) {
        return new TapstateException(IoError.CLEARING_PIPELINE_INPUT_CONFLICT, Map.of("pipeline", pipelineId, "id", artifactId), null);
    }

    /** A pending rebuild keeps its exact authoring dependencies; unrelated configuration remains writable. */
    private void requireRebuildDependenciesUnchanged(ClientSession session, Set<String> changed, boolean changesPipeline) {
        if (changed.isEmpty()) return;
        var recovery=SystemCollections.STORAGE_RECOVERY.on(client.getDatabase(versions.getNamespace().getDatabaseName()))
                .find(session,new Document("_id","cluster")).first();
        if(recovery!=null) {
            requireHistoryResetDependenciesUnchanged(recovery, changed, changesPipeline);
            var pending=MongoStorageRecoveryCommands.pending(recovery);
            if(pending.filter(plan -> plan.phase()==io.tapstate.spi.store.StorageRecoveryCommands.Phase.RUNNING
                    && plan.manifest().selection().extent()!=io.tapstate.spi.store.StorageRecoveryCommands.Extent.SHARED_SRS
                    && !java.util.Collections.disjoint(plan.manifest().definitionHashes().keySet(),changed)
                    && bindings.cachePreparationForTransaction(session).map(value -> value.authScope().equals(plan.originalScope())).orElse(false)).isPresent())
                throw new TapstateException(IoError.PIPELINE_INTENT_FENCED,Map.of(),null);
        }
        var known = new java.util.HashMap<String, Resource>();
        try (var pending = mappings.find(session, new Document("phase", "REBUILDING")).iterator()) {
            while (pending.hasNext()) {
                Document mapping = pending.next();
                if (!(mapping.get("_id") instanceof String pipelineId)) throw unreadable("pipeline", "stateMapping");
                MongoPipelineStateMappings.decode(pipelineId, mapping);
                var queue = new java.util.ArrayDeque<Resource>();
                var root = getInTransaction(session, pipelineId).orElseThrow(() -> unreadable(pipelineId, "references"));
                if (!(root instanceof PipelineResource)) throw unreadable(pipelineId, "references");
                queue.add(root); known.put(root.id(), root); var visited = new HashSet<String>();
                while (!queue.isEmpty()) {
                    Resource resource = queue.remove(); if (!visited.add(resource.id())) continue;
                    if (changed.contains(resource.id())) stateMappings.requireActive(session, pipelineId);
                    for (var edge : io.tapstate.core.dsl.ReferenceGraph.declaredReferences(resource)) {
                        if (changed.contains(edge.id())) stateMappings.requireActive(session, pipelineId);
                        Resource target = known.get(edge.id());
                        if (target == null) {
                            target = getInTransaction(session, edge.id()).orElseThrow(() -> unreadable(pipelineId, "references"));
                            known.put(target.id(), target); queue.add(target);
                        } else if (!visited.contains(target.id())) queue.add(target);
                        if (!edge.kind().equals(target.kind())) throw unreadable(pipelineId, "references");
                    }
                }
            }
        }
    }

    private static void requireHistoryResetDependenciesUnchanged(Document recovery, Set<String> changed, boolean changesPipeline) {
        if (recovery != null && MongoClusterHistoryResetControl.activePlan(recovery).filter(plan -> changesPipeline
                || !java.util.Collections.disjoint(plan.manifest().definitionHashes().keySet(), changed)).isPresent())
            throw new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
    }

    private Map<String, Set<PipelineConnectorNodes.Identity>> privateNodes(ClientSession session) {
        Map<String, Set<PipelineConnectorNodes.Identity>> result = new LinkedHashMap<>();
        for (Document row : read(session, collection("pipeline"), "pipeline")) {
            PipelineResource pipeline = (PipelineResource) decode(row);
            result.put(pipeline.id(), privateNodes(pipeline, id -> find(session, id)));
        }
        return result;
    }

    private Set<PipelineConnectorNodes.Identity> privateNodes(PipelineResource pipeline,
            java.util.function.Function<String, Document> lookup) {
        return PipelineConnectorNodes.of(pipeline, id -> {
            Document definition = lookup.apply(id);
            if (definition == null || !"serve".equals(definition.getString("kind")))
                throw unreadable(id, "serveDefinition");
            return decode(definition);
        });
    }

    private void reservePrivateScopes(ClientSession session,
            Map<String, Set<PipelineConnectorNodes.Identity>> before, List<ArtifactWrite> requested) {
        Map<String, Set<PipelineConnectorNodes.Identity>> after = privateNodes(session);
        Set<String> writtenPipelines = new HashSet<>();
        requested.stream().map(ArtifactWrite::resource).filter(PipelineResource.class::isInstance)
                .forEach(resource -> writtenPipelines.add(resource.id()));
        reservePrivateScopes(session, before, after, writtenPipelines);
    }

    private void reservePrivateScopes(ClientSession session, Map<String, Set<PipelineConnectorNodes.Identity>> before,
            Map<String, Set<PipelineConnectorNodes.Identity>> after, Set<String> writtenPipelines) {
        for (var entry : after.entrySet()) {
            Set<PipelineConnectorNodes.Identity> prior = before.getOrDefault(entry.getKey(), Set.of());
            Set<PipelineConnectorNodes.Identity> current = entry.getValue();
            if (prior.equals(current) && !writtenPipelines.contains(entry.getKey())) continue;
            if (prior.isEmpty() && current.isEmpty()) continue;
            Document cluster = identity.find(session, new Document("_id", "cluster")).first();
            if (cluster == null || !MongoConfigurationDomain.LAYOUT.equals(cluster.get("layoutId"))
                    || !(cluster.get("bindingVersion") instanceof Long binding) || binding < 1) {
                throw new TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, Map.of(), null);
            }
            if (!(cluster.get("clusterId") instanceof String clusterId) || clusterId.isBlank()) {
                throw new TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, Map.of(), null);
            }
            notes.open(session, new RequiredNoteOwner(binding, "pdk.global-state", RequiredNoteOwner.Kind.GLOBAL,
                    clusterId, 0));
            stateMappings.requireActive(session, entry.getKey());
            var mapping = MongoPipelineStateMappings.decode(entry.getKey(),
                    mappings.find(session, new Document("_id", entry.getKey())).first());
            for (var node : prior) {
                notes.reserveAuthoring(session, RequiredNoteOwner.forNode(binding, node.node(), node.purpose(), mapping.stateGeneration()),true);
            }
            for (var node : current) {
                if (prior.contains(node)) continue;
                notes.reserveAuthoring(session, RequiredNoteOwner.forNode(binding, node.node(), node.purpose(), mapping.stateGeneration()),false);
            }
        }
    }

    private void write(ClientSession session, ArtifactWrite write) {
        write(session, write, find(session, write.resource().id()));
    }

    private static void requireWriteIntent(ArtifactWrite write, Document observed) {
        Resource resource = write.resource();
        if (write.intent() == ArtifactWrite.Intent.CREATE_ONLY && observed != null) {
            throw new Refused(resource.id(), ArtifactMutation.ALREADY_EXISTS);
        }
        if (write.intent() == ArtifactWrite.Intent.REPLACE_ONLY) {
            if (observed == null) throw new Refused(resource.id(), ArtifactMutation.NOT_FOUND);
            if (!write.expectedContentHash().equals(observed.getString("contentHash"))) {
                throw new Refused(resource.id(), ArtifactMutation.VERSION_CONFLICT);
            }
        }
    }

    private Document preparePipelineMapping(ClientSession session, Resource resource, Document observed) {
        if (observed != null && "pipeline".equals(observed.getString("kind"))) {
            var mapping = stateMappings.requireActiveRow(session, resource.id());
            if (!"pipeline".equals(resource.kind())) stateMappings.refuseRemoval(session, resource.id());
            else requireSourceRouteEditStillAllowed(session, (PipelineResource) decode(observed), (PipelineResource) resource);
            return mapping;
        }
        if (!"pipeline".equals(resource.kind())) return null;
        return stateMappings.createRow(session, resource.id(), () -> bindings.cachePreparationForTransaction(session)
                .orElseThrow(MongoPipelineRetirementFacts::fenced).businessScope());
    }

    private MongoSourceIdentitySchema.State prepareSourceIdentity(ClientSession session, Resource resource, Document observed) {
        if (SOURCE_KIND.equals(resource.kind())) {
            var state = MongoSourceIdentitySchema.read(session, database, ciphers.current().activeKeyId());
            MongoSourceIdentity.requireWritable(state, observed, resource.id());
            return state;
        }
        if (observed != null && SOURCE_KIND.equals(observed.get("kind"))) {
            requireSourceRemoval(session, observed, resource.id());
        }
        return null;
    }

    private Document write(ClientSession session, ArtifactWrite write, Document observed) {
        Resource resource = write.resource();
        requireWriteIntent(write, observed);
        if (!"pipeline".equals(resource.kind())) stateMappings.requireNoRetainedIdentity(session, resource.id());
        if (observed != null) {
            requireUnmanaged(observed);
            if (SOURCE_KIND.equals(observed.getString("kind")) && resource instanceof SourceResource replacement
                    && (!replacement.srsEnabled() || replacement.mode() == io.tapstate.core.model.SourceMode.SNAPSHOT)
                    && decode(observed) instanceof SourceResource before && before.srsEnabled()) {
                MongoSrsReplicaSettingsStore.refuseSourceShutdown(session, database, resource.id());
                refuseLiveSharedReaders(session, resource.id());
            }
        }
        Document pipelineMapping = preparePipelineMapping(session, resource, observed);
        var sourceState = prepareSourceIdentity(session, resource, observed);
        // Unconditional apply may replace a kind, but must never leave the same id in both tables.
        if (observed != null && !resource.kind().equals(observed.getString("kind"))) {
            collection(observed.getString("kind")).deleteOne(session, new Document("_id", resource.id()));
        }
        Document encoded = codec.encode(resource, session);
        if (resource instanceof io.tapstate.core.model.SourceResource source) {
            encoded = MongoSourceIdentity.decorate(sourceState, observed, source, encoded, ciphers.current());
        }
        collection(resource.kind()).replaceOne(session, new Document("_id", resource.id()), encoded,
                new ReplaceOptions().upsert(true));
        return pipelineMapping;
    }

    private void refuseLiveSharedReaders(ClientSession session, String source) {
        var running = new ArrayList<String>();
        var filter = new Document("targetState", PipelineState.RUNNING.name()).append("deleted", false);
        for (var intent : SystemCollections.PIPELINE_INTENTS.on(database).find(session, filter)
                .projection(new Document("_id", 1))) {
            var id = intent.getString("_id");
            var stored = collection("pipeline").find(session, new Document("_id", id)).first();
            if (stored != null && decode(stored) instanceof PipelineResource pipeline
                    && (pipeline.settings() == null || pipeline.settings().readMode() != io.tapstate.core.model.ReadMode.SNAPSHOT_ONLY
                            || pipeline.replicaSnapshotOnly(name -> getInTransaction(session, name).orElse(null)))
                    && hasSharedReader(session, pipeline, source)) {
                running.add(id);
                if (running.size() == 32) break;
            }
        }
        if (!running.isEmpty()) throw new TapstateException(IoError.SRS_LOG_HAS_RUNNING_CONSUMERS,
                Map.of("source", source, "pipelines", running), null);
    }

    private boolean hasSharedReader(ClientSession session, PipelineResource pipeline, String source) {
        var selected = pipeline.sources().stream().filter(ref -> source.equals(ref.id()))
                .filter(ref -> !(ref instanceof io.tapstate.core.model.SourceRef.Spec spec && Boolean.FALSE.equals(spec.srs()))).toList();
        if (selected.isEmpty()) return false;
        var mapping = SystemCollections.OPERATOR_GENERATIONS.on(database).find(session, new Document("_id", pipeline.id())).first();
        var bindings = mapping == null ? null : MongoPipelineStateMappings.connectorBindings(mapping).orElse(null);
        if (bindings == null || bindings.handoff() != null
                && bindings.handoff().phase() != io.tapstate.spi.store.ConnectorRunBindings.Phase.PUBLISHED) return true;
        return selected.stream().anyMatch(ref -> bindings.find(ref.binding(), io.tapstate.core.model.PipelineNode.Purpose.CAPTURE)
                .filter(binding -> binding.chainId() == null).isEmpty());
    }

    boolean mayReadSharedSource(String pipelineId, String sourceId) {
        return readSnapshot(session -> getInTransaction(session, pipelineId)
                .filter(PipelineResource.class::isInstance).map(PipelineResource.class::cast)
                .map(pipeline -> hasSharedReader(session, pipeline, sourceId)).orElse(true));
    }

    private void requireSourceRouteEditStillAllowed(ClientSession session, PipelineResource before, PipelineResource after) {
        var previous = new HashMap<String, Boolean>();
        for (var ref : before.sources()) if (ref instanceof io.tapstate.core.model.SourceRef.Spec spec && spec.srs() != null) {
            previous.put(ref.binding(), spec.srs());
        }
        boolean changesRoute = after.sources().stream().anyMatch(ref -> ref instanceof io.tapstate.core.model.SourceRef.Spec spec
                && spec.srs() != null && previous.containsKey(ref.binding()) && !spec.srs().equals(previous.get(ref.binding())));
        if (!changesRoute) return;
        // Start and Resume reserve the same CONFIG write revision before publishing their intent.
        var intent = SystemCollections.PIPELINE_INTENTS.on(database).find(session, new Document("_id", after.id()))
                .projection(new Document("targetState", 1).append("deleted", 1)).first();
        if (intent != null && !Boolean.TRUE.equals(intent.get("deleted"))
                && PipelineState.RUNNING.name().equals(intent.get("targetState"))) {
            throw new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
        }
    }

    private <T> T transaction(java.util.function.Function<ClientSession, T> body,
            java.util.function.Function<Refused, T> refusal) {
        return StoreIo.call(() -> {
            try (ClientSession session = client.startSession()) {
                try {
                    return session.withTransaction(() -> {
                        ConfigurationVersion.advance(session, versions, client);
                        return body.apply(session);
                    }, TRANSACTION);
                } catch (Refused refused) {
                    // The driver aborts the transaction before returning a conditional refusal.
                    return refusal.apply(refused);
                }
            }
        });
    }

    @Override
    public void saveAll(List<Resource> artifacts) {
        saveAll(artifacts, Map.of());
    }

    @Override
    public Optional<String> saveAll(List<Resource> artifacts, Map<String, String> expectedContentHashes) {
        Objects.requireNonNull(expectedContentHashes, "expectedContentHashes");
        if (artifacts.isEmpty()) return Optional.empty();
        List<ArtifactWrite> writes = new ArrayList<>(artifacts.stream().map(ArtifactWrite::upsert).toList());
        writes.set(0, writes.getFirst().guardedBy(expectedContentHashes));
        ArtifactBatchWrite outcome = writeAll(writes);
        return outcome.appliedSuccessfully() ? Optional.empty() : Optional.of(outcome.refusedId());
    }

    @Override
    public Optional<Resource> get(String id) {
        Objects.requireNonNull(id, "id");
        return readPointSnapshot(session -> Optional.ofNullable(findForRead(session, id)).map(this::decode));
    }

    @Override public Map<String, Resource> getAll(Set<String> ids) {
        // Point lookups cost one aggregate in a source-only workspace. A full batch visits each kind once.
        if (ids.size() <= collections.size()) return ArtifactStore.super.getAll(ids);
        var requested = List.copyOf(ids);
        return readSnapshot(session -> {
            var found = new LinkedHashMap<String, Resource>();
            for (int at = 0; at < requested.size(); at += INVENTORY_ID_BATCH_SIZE) {
                var page = requested.subList(at, Math.min(at + INVENTORY_ID_BATCH_SIZE, requested.size()));
                var rows = page.stream().mapToLong(id -> 3L * id.length()).sum() <= INVENTORY_ID_BATCH_BYTES
                        ? exactNamedRows(session, Set.copyOf(page), false, kind -> MongoStartConfigRead.boundedValue())
                        : Optional.<Map<String, Document>>empty();
                if (rows.isPresent()) rows.get().forEach((id, raw) -> found.put(id, decode(raw)));
                else for (String id : page) {
                    var raw = findForRead(session, id);
                    if (raw != null) found.put(id, decode(raw));
                }
            }
            return Map.copyOf(found);
        });
    }

    @Override public Optional<io.tapstate.spi.store.SourceBindingSnapshot> sourceBinding(String id) {
        return ordinarySourceBinding(id);
    }

    Optional<io.tapstate.spi.store.SourceBindingSnapshot> retainedCaptureSourceBinding(String id) {
        var budget = sourceBindingBudget();
        return snapshotSourceBinding(id, budget, () -> ordinarySourceBinding(id, budget));
    }

    @Override public Optional<io.tapstate.spi.store.SourceBindingSnapshot> sourceBindingForSinkStartup(String id) {
        var budget = sourceBindingBudget();
        return snapshotSourceBinding(id, budget, () -> ordinarySourceBinding(id, budget));
    }

    private Optional<io.tapstate.spi.store.SourceBindingSnapshot> snapshotSourceBinding(String id, MongoReadBudget budget,
            Supplier<Optional<io.tapstate.spi.store.SourceBindingSnapshot>> fallback) {
        Objects.requireNonNull(id, "id");
        if (MongoValidationClaimObservation.lacksSnapshotRead(client)) return fallback.get();
        return StoreIo.call(() -> {
            var stages = MongoStartConfigRead.root();
            var bounded = new Document(CONDITIONAL, List.of(
                    new Document("$lte", List.of(new Document("$bsonSize", "$$ROOT"), 64 * 1024)), "$$ROOT", false));
            stages.add(new Document("$project", new Document("identity", bounded)));
            stages.add(MongoValidationClaimObservation.lookup(SystemCollections.SCHEMA_MIGRATIONS, "schema", "config",
                    new Document("value", bounded)));
            MongoStartConfigRead.addArtifacts(stages, List.of(id));
            if (ciphers instanceof SourceConfigCipherProvider.Snapshot)
                stages.add(MongoStartConfigRead.boundedLookup(SystemCollections.CLUSTER_KEYS, "sourceKey", "cluster"));
            var selected = budget.database(database).withReadConcern(ReadConcern.SNAPSHOT);
            var captured = SystemCollections.CONFIG_CLUSTER_IDENTITY.on(selected).aggregate(stages).first();
            var identity = captured != null && captured.get("identity") instanceof Document value ? value : null;
            var schema = MongoStartConfigRead.row(captured, "schema", "config")
                    .filter(value -> value.get("value") instanceof Document).map(value -> value.get("value", Document.class));
            var resources = MongoStartConfigRead.artifacts(captured, List.of(id));
            if (identity == null || schema.isEmpty() || resources.isEmpty() || resources.orElseThrow().size() != 1)
                return fallback.get();
            var state = MongoSourceIdentitySchema.read(identity, schema.orElseThrow(), ciphers.current().activeKeyId());
            if (state == null || state.phase() != MongoSourceIdentitySchema.Phase.READY)
                throw MongoSourceIdentitySchema.unavailable(id);
            var stored = resources.orElseThrow().getFirst();
            if (!"source".equals(stored.get("kind"))) return Optional.empty();
            MongoSourceIdentity.read(stored);
            var key = MongoStartConfigRead.boundedRow(captured, "sourceKey", "cluster");
            var cipher = key != null && ciphers instanceof SourceConfigCipherProvider.Snapshot verifier
                    ? verifier.requireCurrent(key) : ciphers.refresh(budget);
            var source = (SourceResource) new EncryptedArtifactCodec(cipher).decode(stored);
            budget.requireRemaining();
            return Optional.of(new io.tapstate.spi.store.SourceBindingSnapshot(source, stored.getString("contentHash"),
                    MongoSourceIdentity.read(stored).binding()));
        });
    }

    private static MongoReadBudget sourceBindingBudget() {
        return new MongoReadBudget(java.time.Duration.ofSeconds(5));
    }

    private Optional<io.tapstate.spi.store.SourceBindingSnapshot> ordinarySourceBinding(String id) {
        return ordinarySourceBinding(id, sourceBindingBudget());
    }

    private Optional<io.tapstate.spi.store.SourceBindingSnapshot> ordinarySourceBinding(String id, MongoReadBudget budget) {
        Objects.requireNonNull(id, "id");
        Document stored = budget.transaction(client, session -> {
            var state = MongoSourceIdentitySchema.read(session, database, ciphers.current().activeKeyId());
            if (state == null || state.phase() != MongoSourceIdentitySchema.Phase.READY) {
                throw MongoSourceIdentitySchema.unavailable(id);
            }
            Document row = find(session, id);
            if (row == null || !"source".equals(row.get("kind"))) { return null; }
            MongoSourceIdentity.read(row);
            return row;
        });
        if (stored == null) { return Optional.empty(); }
        // A single captured row supplies definition and identity; key preparation stays outside the transaction.
        SourceConfigCipher captured = ciphers.refresh(budget);
        var source = (io.tapstate.core.model.SourceResource) new EncryptedArtifactCodec(captured).decode(stored);
        budget.requireRemaining();
        return Optional.of(new io.tapstate.spi.store.SourceBindingSnapshot(source, stored.getString("contentHash"),
                MongoSourceIdentity.read(stored).binding()));
    }

    /** The owning ledger stages all protected writes in this same original CONFIG transaction. */
    boolean fenceSourceBinding(ClientSession session, io.tapstate.spi.store.SourceBindingIdentity expected) {
        return MongoSourceIdentity.fence(session, database, expected, ciphers.current().activeKeyId());
    }

    boolean fenceSourceBinding(ClientSession session,io.tapstate.spi.store.SourceBindingIdentity expected,MongoAlertWriteFacts facts,Document source) {
        return MongoSourceIdentity.fence(session,database,expected,ciphers.current().activeKeyId(),facts.identity(),
                facts.row(SystemCollections.SCHEMA_MIGRATIONS,"config"),source,facts.row(SystemCollections.CLUSTER_KEYS,"cluster"));
    }

    @Override
    public List<Resource> list() {
        return readSnapshot(session -> documents(session).stream().map(this::decode).toList());
    }

    @Override
    public List<Resource> listReadable() {
        return readableInventory().resources();
    }

    private record StartRoot(PipelineResource pipeline, String defaultSourceId) {}

    private StartRoot startRoot(ClientSession session, String id) {
        if (!MongoBindingReadFacts.supported(client)) return null;
        var stages = MongoStartConfigRead.root();
        stages.add(new Document("$project", new Document("root", MongoStartConfigRead.boundedValue())));
        stages.add(MongoStartConfigRead.boundedLookup(SystemCollections.PIPELINES, "pipeline", id));
        stages.add(MongoStartConfigRead.boundedLookup(SystemCollections.STORAGE_BINDING, "binding", "cluster"));
        stages.add(MongoStartConfigRead.boundedLookup(SystemCollections.STORAGE_SETUP, "setup", "cluster"));
        stages.add(MongoStartConfigRead.boundedSingleton(SystemCollections.STORAGE_RECOVERY, "recovery"));
        var defaultId = new Document("$arrayElemAt", List.of("$binding.value.defaultSourceId", 0));
        var version = new Document("$arrayElemAt", List.of("$binding.value.bindingVersion", 0));
        var globalId = new Document("bindingVersion", version).append("namespace", "pdk.global-state");
        stages.add(joinStartRow(SystemCollections.SOURCES, "defaultSource", defaultId));
        stages.add(joinStartRow(SystemCollections.PDK_NOTE_SCOPES, "global", globalId));
        var otherKinds = List.of("pipeline", "transform", "view", "serve");
        for (var kind : otherKinds) {
            stages.add(new Document("$lookup", new Document("from", collection(kind).getNamespace().getCollectionName())
                    .append("as", "occupied_" + kind).append("pipeline", List.of(new Document("$limit", 1),
                            new Document("$project", new Document("_id", 0).append("present", new Document("$literal", true)))))));
        }
        var result = identity.aggregate(session, stages).first();
        if (result == null || !(result.get("root") instanceof Document root) || !"cluster".equals(root.get("_id"))) return null;
        var definition = MongoStartConfigRead.boundedRow(result, "pipeline", id);
        var binding = MongoStartConfigRead.boundedRow(result, "binding", "cluster");
        var setup = MongoStartConfigRead.boundedRow(result, "setup", "cluster");
        var recovery = MongoStartConfigRead.boundedRow(result, "recovery", "cluster");
        if (definition == null || setup == null || recovery == null || binding == null
                || !(binding.get("defaultSourceId") instanceof String sourceId) || !(binding.get("bindingVersion") instanceof Long bindingVersion)
                || !bindingVersion.equals(root.get("bindingVersion")) || bindingVersion <= 0) return null;
        var source = MongoStartConfigRead.boundedRow(result, "defaultSource", sourceId);
        var global = MongoStartConfigRead.boundedRow(result, "global", new Document("bindingVersion", bindingVersion).append("namespace", "pdk.global-state"));
        if (source == null || global == null) return null;
        requireKind(definition, "pipeline");
        var pipeline = (PipelineResource) decode(definition);
        // A populated foreign collection retains its own collation for the collision check.
        boolean conflict = otherKinds.stream().anyMatch(kind -> !result.getList("occupied_" + kind, Document.class).isEmpty()
                && collection(kind).find(session, new Document("_id", sourceId)).projection(new Document("_id", 1)).first() != null);
        bindings.auditedObservationBinding(root, setup, binding, recovery, source, global, conflict);
        return new StartRoot(pipeline, sourceId);
    }

    private static Document joinStartRow(SystemCollections table, String name, Document id) {
        return new Document("$lookup", new Document("from", table.collectionName()).append("as", name)
                .append("let", new Document("id", id)).append("pipeline", List.of(
                        new Document("$match", new Document("$expr", new Document("$eq", List.of("$_id", "$$id")))),
                        new Document("$limit", 2), new Document("$project", new Document("value", MongoStartConfigRead.boundedValue())))));
    }

    @Override public Optional<ReadableInventory> runtimeStartInventory(String pipelineId) {
        Objects.requireNonNull(pipelineId, "pipelineId");
        return readSnapshot(session -> {
            var captured = startRoot(session, pipelineId);
            PipelineResource pipeline;
            Optional<String> binding;
            if (captured == null) {
                var row = find(session, pipelineId, Set.of("pipeline"));
                if (row == null || !pipelineId.equals(row.getString("_id"))) return Optional.empty();
                pipeline = (PipelineResource) decode(row);
                binding = bindings.loadForTransaction(session).map(io.tapstate.spi.store.StorageBinding::defaultSourceId);
            } else {
                pipeline = captured.pipeline();
                binding = Optional.of(captured.defaultSourceId());
            }
            if (binding.isEmpty() && pipeline.view() != null) return Optional.empty();

            var references = new LinkedHashMap<String, Resource>();
            references.put(pipelineId, pipeline);
            var pending = new java.util.ArrayDeque<Resource>();
            pending.add(pipeline);
            while (!pending.isEmpty()) {
                var requested = new LinkedHashMap<String, Set<String>>();
                for (var edge : io.tapstate.core.dsl.ReferenceGraph.declaredReferences(pending.removeFirst())) {
                    var found = references.get(edge.id());
                    if (found != null && !found.kind().equals(edge.kind())) return Optional.empty();
                    if (found == null) requested.computeIfAbsent(edge.kind(), ignored -> new java.util.LinkedHashSet<>()).add(edge.id());
                }
                // The managed target can be used implicitly by an inline or referenced view.
                if (pipeline.view() != null && binding.isPresent() && !references.containsKey(binding.orElseThrow())) {
                    requested.computeIfAbsent("source", ignored -> new java.util.LinkedHashSet<>()).add(binding.orElseThrow());
                }
                for (var entry : requested.entrySet()) {
                    var remaining = entry.getValue();
                    try (var cursor = collection(entry.getKey())
                            .find(session, new Document("_id", new Document("$in", List.copyOf(remaining)))).iterator()) {
                        while (cursor.hasNext()) {
                            var found = cursor.next();
                            requireKind(found, entry.getKey());
                            if (!remaining.remove(found.getString("_id"))) return Optional.empty();
                            var decoded = decode(found);
                            if (references.putIfAbsent(decoded.id(), decoded) != null) return Optional.empty();
                            if (decoded instanceof io.tapstate.core.model.ServeResource) pending.add(decoded);
                        }
                    }
                    if (!remaining.isEmpty()) return Optional.empty();
                }
            }
            return Optional.of(new ReadableInventory(List.copyOf(references.values()), Optional.empty(), binding,
                    references.keySet()));
        });
    }

    @Override public Optional<ReadableInventory> draftPublicationInventory(PipelineResource candidate) {
        return definitionInventory(candidate, true);
    }

    @Override public Optional<ReadableInventory> startPlanningInventory(PipelineResource candidate) {
        return definitionInventory(candidate, false);
    }

    Optional<Resource> capturedStartDefinition(Document snapshot, String pipelineId) {
        return MongoStartConfigRead.artifacts(snapshot, List.of(pipelineId))
                .filter(rows -> rows.size() == 1).map(rows -> decode(rows.getFirst()));
    }

    Optional<ReadableInventory> capturedStartInventory(PipelineResource candidate,
            io.tapstate.spi.store.CacheBusinessScope expected) {
        if (candidate.serve() instanceof io.tapstate.core.model.ServeBlock.Use
                || MongoValidationClaimObservation.lacksSnapshotRead(client)) return Optional.empty();
        var refs = new java.util.LinkedHashSet<String>();
        io.tapstate.core.dsl.ReferenceGraph.declaredReferences(candidate).forEach(edge -> refs.add(edge.id()));
        // Both reserved IDs are read using the same snapshot as the published binding.
        refs.add(io.tapstate.spi.store.StorageBinding.defaultSourceId(io.tapstate.spi.store.StorageBinding.Mode.OP));
        refs.add(io.tapstate.spi.store.StorageBinding.defaultSourceId(io.tapstate.spi.store.StorageBinding.Mode.CLOUD));
        if (refs.size() > 16) return Optional.empty();
        var ids = List.copyOf(refs);
        return StoreIo.call(() -> {
            var stages = MongoStartConfigRead.root();
            MongoStartConfigRead.addBinding(stages);
            MongoStartConfigRead.addArtifacts(stages, ids);
            var snapshot = MongoStartConfigRead.snapshot(database, stages);
            var binding = MongoStartConfigRead.binding(snapshot, bindings, expected);
            var rows = MongoStartConfigRead.artifacts(snapshot, ids);
            if (binding.isEmpty() || rows.isEmpty()) return Optional.empty();
            String managed = binding.orElseThrow().defaultSourceId();
            Object managedHash = MongoStartConfigRead.row(snapshot, "binding", "cluster").orElseThrow().get("sourceHash");
            var values = new ArrayList<Resource>();
            var exact = new java.util.HashSet<String>();
            for (var raw : rows.orElseThrow()) {
                try {
                    var value = decode(raw);
                    exact.add(value.id());
                    if (managed.equals(value.id()) && (!(value instanceof SourceResource)
                            || !MongoStorageBindingStore.DEFAULT_ROLE.equals(raw.get(SYSTEM_ROLE))
                            || !CanonicalHash.of(value).equals(managedHash))) return Optional.empty();
                    values.add(value);
                } catch (TapstateException failure) {
                    if (failure.code() != IoError.DOCUMENT_UNREADABLE) throw failure;
                    return Optional.empty();
                }
            }
            if (!exact.contains(managed)) return Optional.empty();
            return Optional.of(new ReadableInventory(values, Optional.empty(), Optional.of(managed), exact));
        });
    }

    private Optional<ReadableInventory> definitionInventory(PipelineResource candidate, boolean includePipeline) {
        // A reused Serve may introduce more Source ids after the first lookup.
        if (candidate.serve() instanceof io.tapstate.core.model.ServeBlock.Use) return Optional.empty();
        var ids = new java.util.LinkedHashSet<String>();
        if (includePipeline) {
            ids.add(candidate.id());
            if (candidate.view() != null) {
                // A managed View Store may have no author label and is not a declared dependency.
                ids.add(io.tapstate.spi.store.StorageBinding.defaultSourceId(io.tapstate.spi.store.StorageBinding.Mode.OP));
                ids.add(io.tapstate.spi.store.StorageBinding.defaultSourceId(io.tapstate.spi.store.StorageBinding.Mode.CLOUD));
            }
        }
        io.tapstate.core.dsl.ReferenceGraph.declaredReferences(candidate).forEach(edge -> ids.add(edge.id()));
        if (ids.size() > 128) return Optional.empty();
        return readSnapshot(session -> {
            var found = publicationRows(session, ids, true, null);
            if (found.isEmpty()) return Optional.empty();
            var resources = new ArrayList<Resource>();
            for (var row : found.orElseThrow().values()) {
                try {
                    resources.add(decode(row));
                } catch (TapstateException failure) {
                    if (failure.code() != IoError.DOCUMENT_UNREADABLE) throw failure;
                    return Optional.empty();
                }
            }
            return Optional.of(new ReadableInventory(resources, Optional.empty(), Optional.empty(),
                    Set.copyOf(found.orElseThrow().keySet())));
        });
    }

    /** Match the requested keys using each collection's own collation inside the same snapshot. */
    private Optional<Map<String, Document>> publicationRows(ClientSession session, Set<String> ids, boolean includeStore,
            String materializeId) {
        return exactNamedRows(session, ids, includeStore, kind -> {
            if (materializeId == null || "serve".equals(kind)) return "$$ROOT";
            return new Document(CONDITIONAL, List.of(
                    new Document("$eq", List.of("$_id", new Document("$literal", materializeId))),
                    "$$ROOT", versionHeader()));
        });
    }

    private Optional<Map<String, Document>> exactNamedRows(ClientSession session, Set<String> ids,
            boolean includeStore, java.util.function.Function<String, Object> selectRow) {
        var requested = List.copyOf(ids);
        var result = new LinkedHashMap<String, Document>();
        for (var entry : collections.entrySet()) {
            Document filter = new Document("_id", new Document("$in", requested));
            if (includeStore && "source".equals(entry.getKey())) filter = new Document("$or",
                    List.of(filter, new Document("body.metadata.labels.store", "true")));
            var projection = new Document("row", selectRow.apply(entry.getKey())).append(MATCHED_IDS, matchingRequestedIds(requested));
            try (var cursor = entry.getValue().aggregate(session, List.of(new Document("$match", filter),
                    new Document("$project", projection))).batchSize(32).iterator()) {
                while (cursor.hasNext()) {
                    var selected = cursor.next();
                    if (!(selected.get("row") instanceof Document row)) return Optional.empty();
                    requireKind(row, entry.getKey());
                    String id = row.getString("_id");
                    var keys = selected.getList(MATCHED_IDS, String.class);
                    if (!keys.equals(ids.contains(id) ? List.of(id) : List.of())
                            || result.putIfAbsent(id, row) != null) return Optional.empty();
                }
            }
        }
        return Optional.of(result);
    }

    @Override
    public ReadableInventory readableInventory() {
        return readInventorySnapshot(session -> {
            List<Document> stored = documents(session, inventorySlices(session));
            Set<String> populated = new HashSet<>();
            Map<String, Resource> readable = new LinkedHashMap<>();
            for (Document document : stored) {
                populated.add(document.getString("kind"));
                decodeReadable(document).ifPresent(resource -> readable.put(resource.id(), resource));
            }
            var resources = new ArrayList<Resource>();
            var exactLookupIds = new HashSet<String>();
            List<String> readableIds = List.copyOf(readable.keySet());
            for (int at = 0; at < readableIds.size(); at += INVENTORY_ID_BATCH_SIZE) {
                var ids = readableIds.subList(at, Math.min(at + INVENTORY_ID_BATCH_SIZE, readableIds.size()));
                if (exactInventoryBatch(session, ids, populated)) {
                    ids.forEach(id -> resources.add(readable.get(id)));
                    exactLookupIds.addAll(ids);
                } else {
                    appendPointLookups(session, ids, populated, readable, resources, exactLookupIds);
                }
            }
            return new ReadableInventory(resources, Optional.empty(), Optional.empty(), exactLookupIds);
        });
    }

    private <T> T readPointSnapshot(java.util.function.Function<ClientSession, T> body) {
        if (!MongoReadBudget.supportsSnapshotReads(client)) return readSnapshot(body);
        return StoreIo.call(() -> {
            try (var session = client.startSession(com.mongodb.ClientSessionOptions.builder().snapshot(true).build())) {
                return body.apply(session);
            } catch (com.mongodb.MongoException failure) {
                if (!failure.hasErrorLabel(com.mongodb.MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL)) throw failure;
                // Restart the complete identity check with the original transaction retry protocol.
                return readSnapshot(body);
            }
        });
    }

    private <T> T readInventorySnapshot(java.util.function.Function<ClientSession, T> body) {
        if (!MongoReadBudget.supportsSnapshotReads(client)) return readSnapshot(body);
        return StoreIo.call(() -> {
            try (var session = client.startSession(com.mongodb.ClientSessionOptions.builder().snapshot(true).build())) {
                return body.apply(session);
            }
        });
    }

    private Map<String, List<Document>> inventorySlices(ClientSession session) {
        if (!MongoReadBudget.supportsSnapshotReads(client)) return Map.of();
        // Five slices of at most seventeen 64 KiB documents stay below the BSON result limit.
        // The extra row proves overflow even when a document cannot be captured inline.
        var capture = List.of(new Document(LIMIT_STAGE, INVENTORY_INLINE_ROWS + 1),
                new Document(PROJECT_STAGE, new Document("_id", 0).append(VALUE_FIELD, MongoStartConfigRead.boundedValue())));
        var stages = new ArrayList<Document>();
        stages.addAll(capture);
        stages.add(new Document("$facet", new Document(SOURCE_KIND, List.of(new Document(LIMIT_STAGE, INVENTORY_INLINE_ROWS + 1)))));
        for (var entry : collections.entrySet()) {
            if (entry.getKey().equals(SOURCE_KIND)) continue;
            stages.add(new Document(LOOKUP_STAGE, new Document("from", entry.getValue().getNamespace().getCollectionName())
                    .append(PIPELINE_SLOT, capture).append("as", entry.getKey())));
        }
        var row = collection(SOURCE_KIND).aggregate(session, stages).first();
        if (row == null) return Map.of();
        var complete = new LinkedHashMap<String, List<Document>>();
        for (String kind : collections.keySet()) {
            var slice = row.getList(kind, Document.class);
            if (slice.size() > INVENTORY_INLINE_ROWS || slice.stream().anyMatch(value -> !(value.get(VALUE_FIELD) instanceof Document))) continue;
            complete.put(kind, slice.stream().map(value -> value.get(VALUE_FIELD, Document.class)).toList());
        }
        return complete;
    }

    private Optional<Resource> decodeReadable(Document stored) {
        try {
            return Optional.of(decode(stored));
        } catch (TapstateException failure) {
            if (failure.code() != IoError.DOCUMENT_UNREADABLE) throw failure;
            return Optional.empty();
        }
    }

    private void appendPointLookups(ClientSession session, List<String> ids, Set<String> populated,
            Map<String, Resource> readable, List<Resource> resources, Set<String> exactLookupIds) {
        for (String id : ids) {
            try {
                Document found = find(session, id, populated);
                Resource resource = found == null ? null : readable.get(found.getString("_id"));
                if (resource == null) continue;
                resources.add(resource);
                if (id.equals(resource.id())) exactLookupIds.add(id);
            } catch (TapstateException failure) {
                if (failure.code() != IoError.DOCUMENT_UNREADABLE) throw failure;
            }
        }
    }

    private static Document matchingRequestedIds(List<String> ids) {
        return new Document("$filter", new Document("input", new Document("$literal", ids))
                .append("as", "requestedId").append("cond", new Document("$eq", List.of("$$requestedId", "$_id"))));
    }

    private boolean exactInventoryBatch(ClientSession session, List<String> ids, Set<String> populated) {
        // Three bytes per UTF-16 code unit bounds the UTF-8 size, including surrogate pairs.
        if (ids.stream().mapToLong(id -> 3L * id.length()).sum() > INVENTORY_ID_BATCH_BYTES) return false;
        var filter = new Document("_id", new Document("$in", ids));
        // The collection's default collation applies to both the indexed match and the comparison
        // against every requested ID. Java equality then distinguishes an exact ID from an alias.
        var boundedId = new Document(CONDITIONAL, List.of(
                new Document("$lte", List.of(new Document("$strLenBytes", "$_id"), INVENTORY_ID_BATCH_BYTES)),
                "$_id", false));
        var stages = List.of(Aggregates.match(filter),
                Aggregates.project(new Document("_id", boundedId).append(MATCHED_IDS, matchingRequestedIds(ids))));
        var remaining = new HashSet<>(ids);
        for (var entry : collections.entrySet()) {
            if (!populated.contains(entry.getKey())) continue;
            try (var cursor = entry.getValue().aggregate(session, stages).batchSize(INVENTORY_ID_BATCH_SIZE).iterator()) {
                while (cursor.hasNext()) {
                    var row = cursor.next();
                    if (!(row.get("_id") instanceof String id)
                            || !row.getList(MATCHED_IDS, String.class).equals(List.of(id))
                            || !remaining.remove(id)) return false;
                }
            }
        }
        return remaining.isEmpty();
    }

    @Override public ReadableInventory readableInventory(String kind, String id) {
        return StoreIo.call(() -> {
            var row = collection(kind).find(new Document("_id", id)).first();
            if (row == null) return new ReadableInventory(List.of(), Optional.empty());
            requireKind(row, kind);
            var managed = SOURCE_KIND.equals(kind) && MongoStorageBindingStore.DEFAULT_ROLE.equals(row.get(SYSTEM_ROLE))
                    ? Optional.of(row.getString("_id")) : Optional.<String>empty();
            return new ReadableInventory(List.of(decode(row)), Optional.empty(), managed);
        });
    }

    @Override public ReadableInventory readableInventory(String kind, Set<String> ids) {
        return readableInventory(kind, ids, true);
    }

    @Override public ReadableInventory readableInventory(String kind, Set<String> ids, boolean verifyUntypedLookup) {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(ids, "ids");
        if (ids.isEmpty() || !collections.containsKey(kind)) {
            return new ReadableInventory(List.of(), Optional.empty());
        }
        var requested = List.copyOf(ids);
        return readPointSnapshot(session -> readInventoryBatches(session, kind, requested, verifyUntypedLookup));
    }

    private ReadableInventory readInventoryBatches(ClientSession session, String kind, List<String> requested,
            boolean verifyUntypedLookup) {
        var resources = new ArrayList<Resource>(requested.size());
        var exactIds = new HashSet<String>(requested.size());
        Optional<String> managed = Optional.empty();
        Set<String> occupiedOthers = null;
        for (List<String> chunk : chunkIds(requested)) {
            var inventory = readInventoryChunk(session, kind, chunk);
            resources.addAll(inventory.resources());
            var chunkExact = inventory.exactLookupIds();
            if (verifyUntypedLookup && !chunkExact.isEmpty()) {
                if (occupiedOthers == null) occupiedOthers = occupiedOtherKinds(session, kind);
                if (!anotherKindMatches(session, occupiedOthers, chunkExact)) exactIds.addAll(chunkExact);
            }
            if (managed.isEmpty()) managed = inventory.managedDefaultSourceId();
        }
        return new ReadableInventory(resources, Optional.empty(), managed, exactIds);
    }

    private ReadableInventory readInventoryChunk(ClientSession session, String kind, List<String> chunk) {
        var requested = Set.copyOf(chunk);
        var resources = new ArrayList<Resource>(chunk.size());
        var exactIds = new HashSet<String>(chunk.size());
        var filter = new Document("_id", new Document("$in", chunk));
        Optional<String> managed = Optional.empty();
        boolean aliasMatched = false;
        try (var cursor = collection(kind).find(session, filter).iterator()) {
            while (cursor.hasNext()) {
                var row = cursor.next();
                requireKind(row, kind);
                String id = row.getString("_id");
                boolean exactMatch = requested.contains(id);
                if (!exactMatch) {
                    aliasMatched = true;
                    if (chunk.size() != 1) continue;
                }
                if (SOURCE_KIND.equals(kind) && MongoStorageBindingStore.DEFAULT_ROLE.equals(row.get(SYSTEM_ROLE))) {
                    managed = Optional.of(id);
                }
                Resource decoded = decode(row);
                if (exactMatch && !id.equals(decoded.id())) continue;
                if (exactMatch) exactIds.add(id);
                resources.add(decoded);
            }
        }
        if (aliasMatched) exactIds.clear();
        return new ReadableInventory(resources, Optional.empty(), managed, exactIds);
    }

    private Set<String> occupiedOtherKinds(ClientSession session, String kind) {
        if (!MongoBindingReadFacts.supported(client)) return otherKinds(kind);
        var stages = new ArrayList<Document>();
        stages.add(new Document(LIMIT_STAGE, 1));
        stages.add(new Document(PROJECT_STAGE, new Document("_id", 0).append("present", new Document("$literal", true))));
        stages.add(new Document("$facet", new Document("probe", List.of(new Document(LIMIT_STAGE, 1)))));
        for (var entry : collections.entrySet()) {
            if (!entry.getKey().equals(kind)) stages.add(MongoBindingReadFacts.occupancy(entry.getValue()));
        }
        var envelope = collection(kind).aggregate(session, stages).first();
        if (envelope == null) return otherKinds(kind);
        var occupied = new LinkedHashSet<String>();
        for (var entry : collections.entrySet()) {
            if (entry.getKey().equals(kind)) continue;
            var rows = envelope.getList(entry.getValue().getNamespace().getCollectionName(), Document.class);
            if (rows == null || !rows.isEmpty()) occupied.add(entry.getKey());
        }
        return occupied;
    }

    private Set<String> otherKinds(String kind) {
        var others = new LinkedHashSet<String>();
        for (String candidate : collections.keySet()) {
            if (!candidate.equals(kind)) others.add(candidate);
        }
        return others;
    }

    private boolean anotherKindMatches(ClientSession session, Set<String> occupiedOthers, Set<String> ids) {
        // Each populated collection evaluates IDs with its own collation inside the captured snapshot.
        if (occupiedOthers.isEmpty()) return false;
        var filter = new Document("_id", new Document("$in", List.copyOf(ids)));
        for (String other : occupiedOthers) {
            if (collection(other).find(session, filter).projection(new Document("_id", 1)).first() != null) return true;
        }
        return false;
    }

    private static List<List<String>> chunkIds(List<String> ids) {
        var chunks = new ArrayList<List<String>>();
        var current = new ArrayList<String>();
        long bytes = 0L;
        for (String id : ids) {
            Objects.requireNonNull(id, "id");
            long estimated = 3L * id.length();
            if (!current.isEmpty() && (current.size() >= INVENTORY_ID_BATCH_SIZE || bytes + estimated > INVENTORY_ID_BATCH_BYTES)) {
                chunks.add(current);
                current = new ArrayList<>();
                bytes = 0L;
            }
            current.add(id);
            bytes += estimated;
        }
        if (!current.isEmpty()) chunks.add(current);
        return chunks;
    }

    @Override public ReadableInventory readableInventory(String kind) {
        return StoreIo.call(() -> {
            var resources = new ArrayList<Resource>();
            Optional<String> managed = Optional.empty();
            try (var cursor = collection(kind).find().iterator()) {
                while (cursor.hasNext()) {
                    var document = cursor.next(); requireKind(document, kind);
                    if (SOURCE_KIND.equals(kind) && MongoStorageBindingStore.DEFAULT_ROLE.equals(document.get(SYSTEM_ROLE)))
                        managed = Optional.of(document.getString("_id"));
                    try { resources.add(decode(document)); }
                    catch (TapstateException failure) { if (failure.code() != IoError.DOCUMENT_UNREADABLE) throw failure; }
                }
            }
            return new ReadableInventory(resources, Optional.empty(), managed);
        });
    }

    @Override
    public List<StoredArtifactRecord> listStored() {
        return readSnapshot(session -> documents(session).stream().map(this::browse).toList());
    }

    @Override
    public List<StoredArtifactRecord> listStored(String kind) {
        Objects.requireNonNull(kind, "kind");
        if (!collections.containsKey(kind)) return List.of();
        return readSnapshot(session -> {
            List<Document> selected = read(session, collection(kind), kind);
            if (!selected.isEmpty()) {
                List<String> ids = selected.stream().map(row -> row.getString("_id")).toList();
                for (var entry : collections.entrySet()) {
                    if (entry.getKey().equals(kind)) continue;
                    Document collision = entry.getValue().find(session,
                            new Document("_id", new Document("$in", ids))).projection(new Document("_id", 1)).first();
                    if (collision != null) throw unreadable(String.valueOf(collision.get("_id")), "identity");
                }
            }
            return selected.stream().map(this::browse).toList();
        });
    }

    /** Verifies encrypted Source bodies at open without retaining the entire inventory in memory. */
    void verifySourceEnvelopes() {
        readSnapshot(session -> {
            try (MongoCursor<Document> cursor = collection("source").find(session).iterator()) {
                while (cursor.hasNext()) {
                    Document source = cursor.next();
                    requireKind(source, "source");
                    codec.decode(source);
                }
            }
            return null;
        });
    }

    private <T> T readSnapshot(java.util.function.Function<ClientSession, T> body) {
        return StoreIo.call(() -> {
            try (ClientSession session = client.startSession()) {
                return session.withTransaction(() -> body.apply(session), TRANSACTION);
            }
        });
    }

    /** Empty namespaces can be excluded in one snapshot without borrowing another collection's collation. */
    private Document findForRead(ClientSession session, String id) {
        return findForRead(session, id, null);
    }

    private Document findForRead(ClientSession session, String id, Document preloadedPipeline) {
        if (!MongoBindingReadFacts.supported(client)) return find(session, id);
        var source = collection(SOURCE_KIND);
        var stages = new ArrayList<Document>();
        stages.add(new Document(MATCH_STAGE, new Document("_id", id)));
        stages.add(new Document(LIMIT_STAGE, 1));
        // Wrapping a near-limit BSON document would exceed the aggregate result limit.
        stages.add(new Document(PROJECT_STAGE, new Document("_id", 0)
                .append(VALUE_FIELD, MongoStartConfigRead.boundedValue())));
        // A facet returns one envelope even when no Source matches the requested ID.
        stages.add(new Document("$facet", new Document(SOURCE_KIND, List.of(new Document(LIMIT_STAGE, 1)))));
        for (var entry : collections.entrySet()) {
            if (entry.getKey().equals(SOURCE_KIND)) continue;
            stages.add(MongoBindingReadFacts.occupancy(entry.getValue()));
        }
        var envelope = source.aggregate(session, stages).first();
        if (envelope == null) return find(session, id);
        Document found = capturedSource(session, id, envelope.getList(SOURCE_KIND, Document.class)).orElse(null);
        for (var entry : collections.entrySet()) {
            if (entry.getKey().equals(SOURCE_KIND)
                    || envelope.getList(entry.getValue().getNamespace().getCollectionName(), Document.class).isEmpty()) continue;
            var candidate = readNonSourceCandidate(session, id, entry.getKey(), entry.getValue(), preloadedPipeline);
            if (candidate != null) {
                if (found != null) throw unreadable(id, IDENTITY_FIELD);
                found = candidate;
            }
        }
        return found;
    }

    private Document readNonSourceCandidate(ClientSession session, String id, String kind,
            MongoCollection<Document> collection, Document preloadedPipeline) {
        // Populated kinds still evaluate their own ID predicate, including historical collations.
        var candidate = PIPELINE_SLOT.equals(kind) && preloadedPipeline != null
                ? preloadedPipeline
                : collection.find(session, new Document("_id", id)).first();
        if (candidate != null) requireKind(candidate, kind);
        return candidate;
    }

    private Optional<Document> capturedSource(ClientSession session, String id, List<Document> sources) {
        if (sources.isEmpty()) return Optional.empty();
        var source = collection(SOURCE_KIND);
        var found = sources.getFirst().get(VALUE_FIELD) instanceof Document captured
                ? captured : source.find(session, new Document("_id", id)).first();
        if (found != null) requireKind(found, SOURCE_KIND);
        return Optional.ofNullable(found);
    }

    private Document find(ClientSession session, String id) {
        return find(session, id, collections.keySet());
    }

    private Document find(ClientSession session, String id, Set<String> selectedKinds) {
        Document found = null;
        for (var entry : collections.entrySet()) {
            if (!selectedKinds.contains(entry.getKey())) continue;
            Document candidate = entry.getValue().find(session, new Document("_id", id)).first();
            if (candidate == null) continue;
            requireKind(candidate, entry.getKey());
            if (found != null) throw unreadable(id, "identity");
            found = candidate;
        }
        return found;
    }

    private List<Document> documents(ClientSession session) {
        return documents(session, Map.of());
    }

    private List<Document> documents(ClientSession session, Map<String, List<Document>> captured) {
        List<Document> documents = new ArrayList<>();
        for (var entry : collections.entrySet()) {
            var slice = captured.get(entry.getKey());
            if (slice == null) documents.addAll(read(session, entry.getValue(), entry.getKey()));
            else {
                slice.forEach(document -> requireKind(document, entry.getKey()));
                documents.addAll(slice);
            }
        }
        Set<String> ids = new HashSet<>();
        for (Document document : documents) {
            if (!ids.add(document.getString("_id"))) throw unreadable(document.getString("_id"), "identity");
        }
        return documents;
    }

    private List<Document> read(ClientSession session, MongoCollection<Document> collection, String kind) {
        List<Document> documents = new ArrayList<>();
        try (MongoCursor<Document> cursor = collection.find(session).iterator()) {
            while (cursor.hasNext()) {
                Document document = cursor.next();
                requireKind(document, kind);
                documents.add(document);
            }
        }
        return documents;
    }

    private static void requireUnmanaged(Document document) {
        if (document.containsKey(SYSTEM_ROLE)) {
            throw new TapstateException(StoreError.DEFAULT_SOURCE_PROTECTED, Map.of(), null);
        }
    }

    private static void requireKind(Document document, String kind) {
        if (!(document.get("_id") instanceof String id) || id.isBlank() || !kind.equals(document.get("kind"))) {
            throw unreadable(String.valueOf(document.get("_id")), "kind");
        }
    }

    private MongoCollection<Document> collection(String kind) {
        MongoCollection<Document> table = collections.get(kind);
        if (table == null) throw new IllegalArgumentException("unsupported configuration resource kind");
        return table;
    }

    Resource decode(Document document) {
        Resource resource = codec.decode(document);
        String id = document.getString("_id");
        if (!id.equals(resource.id()) || !resource.kind().equals(document.get("kind"))
                || !CanonicalHash.of(resource).equals(document.get("contentHash"))) throw unreadable(id, "body");
        return resource;
    }

    private StoredArtifactRecord browse(Document document) {
        String id = document.getString("_id");
        String kind = document.getString("kind");
        String hash = document.get("contentHash") instanceof String value ? value : null;
        try {
            return new StoredArtifactRecord(id, kind, WRITER.write(decode(document)), hash, true);
        } catch (TapstateException invalid) {
            if (invalid.code() != IoError.DOCUMENT_UNREADABLE) throw invalid;
            return new StoredArtifactRecord(id, kind, null, hash, false);
        }
    }

    private static TapstateException unreadable(String id, String field) {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", id, "field", field), null);
    }

    /** Internal transaction control: a refused condition must abort sibling writes and the revision. */
    static final class Refused extends RuntimeException {
        private final String id;
        private final ArtifactMutation outcome;

        private Refused(String id, ArtifactMutation outcome) {
            super(null, null, false, false);
            this.id = id;
            this.outcome = outcome;
        }
    }
}
