package io.tapstate.adapters.mongostore;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.mongodb.client.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.*;
import java.util.*;
import org.bson.Document;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

/** Batch inventory preserves fault isolation and collection-local collation. */
@io.tapstate.testsupport.RequiresDocker
class ReadableArtifactInventoryIT {
    static MongoDBContainer mongo;
    static MongoClient client;
    static final DslParser parser=new DslParser();
    @BeforeAll static void start() {
        mongo=new MongoDBContainer(DockerImageName.parse(System.getProperty("tapstate.test.inventory.mongo-image", "mongo:7.0"))
                    .asCompatibleSubstituteFor("mongo"))
            .withTmpFs(Map.of("/data/db","rw","/data/configdb","rw"))
            .withCreateContainerCmdModifier(cmd->cmd.getHostConfig().withMemory(768L*1024*1024).withNanoCPUs(1_000_000_000L))
            .withCommand("--replSet","docker-rs","--bind_ip_all","--wiredTigerCacheSizeGB","0.25","--setParameter","enableTestCommands=1");
        io.tapstate.testsupport.ContainerLabels.configure(mongo);
        mongo.start();client=MongoClients.create(mongo.getReplicaSetUrl());
    }
    @AfterAll static void stop() {if(client!=null)client.close();if(mongo!=null)mongo.close();}
    Resource serve(String id) {return parser.parse("version: tapstate/v1\nkind: serve\nid: "+id+"\n");}
    StoredArtifactRecord readable(String id) {return StoredArtifactRecord.of(serve(id));}
    @Test void defaultRetainsUnreadableDisappearanceAndReadTimeCorruptionBehavior() {
        ArtifactStore store=mock(ArtifactStore.class,CALLS_REAL_METHODS);
        Resource normal=serve("normal");
        when(store.listStored()).thenReturn(List.of(StoredArtifactRecord.of(normal),new StoredArtifactRecord("bad","pipeline",null,null,false),readable("gone"),readable("changed")));
        when(store.get("normal")).thenReturn(Optional.of(normal));when(store.get("gone")).thenReturn(Optional.empty());
        when(store.get("changed")).thenThrow(new TapstateException(IoError.DOCUMENT_UNREADABLE,Map.of("id","changed","field","body"),null));
        assertThat(store.listReadable()).containsExactly(normal);
        verify(store,never()).get("bad");
    }
    @Test void defaultPropagatesOtherCodedFailures() {
        ArtifactStore store=mock(ArtifactStore.class,CALLS_REAL_METHODS);
        var failure=new TapstateException(IoError.SOURCE_IDENTITY_UNAVAILABLE,Map.of("id","failed"),null);
        when(store.listStored()).thenReturn(List.of(readable("failed")));when(store.get("failed")).thenThrow(failure);
        assertThatThrownBy(store::listReadable).isSameAs(failure);
    }
    @Test void defaultPropagatesProgrammerFailures() {
        ArtifactStore store=mock(ArtifactStore.class,CALLS_REAL_METHODS);var failure=new IllegalStateException("fixture invariant");
        when(store.listStored()).thenReturn(List.of(readable("failed")));when(store.get("failed")).thenThrow(failure);
        assertThatThrownBy(store::listReadable).isSameAs(failure);
    }
    @Test void mongoDecodesEncryptedSourceAndSkipsOnlyCorruptBodies() {
        withStore((store,db,codec)->{
            Resource source=new SourceResource("src",null,"mongodb",Map.of("uri","mongodb://fixture:secret@localhost/db"),null,null,null,null);
            Resource normal=serve("normal");
            var encrypted=codec.encode(source);assertThat(encrypted.toJson()).doesNotContain("fixture:secret");
            SystemCollections.SOURCES.on(db).insertOne(encrypted);
            SystemCollections.SERVE_DEFINITIONS.on(db).insertMany(List.of(codec.encode(normal),new Document("_id","bad").append("kind","serve").append("body","corrupt")));
            assertThat(store.listReadable()).containsExactlyInAnyOrder(source,normal);
            assertThat(store.listReadable().stream().map(CanonicalHash::of).toList()).containsExactlyInAnyOrder(CanonicalHash.of(source),CanonicalHash.of(normal));
            assertThatThrownBy(store::list).isInstanceOfSatisfying(TapstateException.class,e->assertThat(e.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThat(store.listStored()).filteredOn(row->!row.readable()).extracting(StoredArtifactRecord::id).containsExactly("bad");
        });
    }
    @Test void mongoPropagatesOtherCodedDecodeFailures() {
        withStore((store,db,codec)->{
            Resource source=new SourceResource("src",null,"mongodb",Map.of("uri","mongodb://localhost/db"),null,null,null,null);
            SystemCollections.SOURCES.on(db).insertOne(codec.encode(source));
            var provider=mock(SourceConfigCipherProvider.class);
            var failure=new TapstateException(IoError.SOURCE_IDENTITY_UNAVAILABLE,Map.of("id","src"),null);
            when(provider.current()).thenThrow(failure);
            var failing=new MongoConfigurationArtifactStore(client,db,provider);
            assertThatThrownBy(failing::listReadable).isSameAs(failure);
        });
    }
    @Test void typedInventoryReadsOneCollectionAndRetainsManagedIdentityWithoutAuditingOtherKinds() {
        withStore((unused,db,codec)->{
            Resource source=new SourceResource("atlas-store",null,"mongodb",Map.of("uri","mongodb://fixture:secret@localhost/db"),null,null,null,null);
            var stored=codec.encode(source).append("systemRole",MongoStorageBindingStore.DEFAULT_ROLE);
            SystemCollections.SOURCES.on(db).insertMany(List.of(stored,new Document("_id","broken").append("kind","source").append("body","invalid")));
            SystemCollections.PIPELINES.on(db).insertOne(new Document("_id","atlas-store").append("kind","pipeline").append("body","invalid"));
            var settings=com.mongodb.MongoClientSettings.builder().applyConnectionString(new com.mongodb.ConnectionString(mongo.getReplicaSetUrl()))
                    .addCommandListener(MongoCommandObservation.LISTENER).build();
            try(var reader=MongoClients.create(settings)) {
                reader.getDatabase(db.getName()).runCommand(new Document("ping",1));
                var typed=new MongoConfigurationArtifactStore(reader,reader.getDatabase(db.getName()),new SourceConfigCipher(new byte[32]));
                try(var diagnostics=MongoHttpDiagnosticsScope.open()) {
                    var inventory=typed.readableInventory("source");
                    assertThat(inventory.resources()).containsExactly(source);
                    assertThat(inventory.managedDefaultSourceId()).contains("atlas-store");
                    assertThat(((Number)((Map<?,?>)diagnostics.snapshot().get("mongo")).get("started")).intValue()).isEqualTo(1);
                    assertThat(diagnostics.snapshot().get("complete")).isEqualTo(true);
                }
                assertThatThrownBy(typed::listReadable).isInstanceOf(TapstateException.class);
            }
        });
    }

    @Test void pointReadsSkipEmptyKindsWithoutScanningPopulatedBodies() {
        withStore((unused, db, codec) -> {
            Resource source = new SourceResource("src", null, "mongodb", Map.of("uri", "mongodb://localhost/db"),
                    null, null, null, null);
            SystemCollections.SOURCES.on(db).insertOne(codec.encode(source));
            SystemCollections.SERVE_DEFINITIONS.on(db).insertOne(codec.encode(serve("unrelated")));
            var settings = com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(mongo.getReplicaSetUrl()))
                    .addCommandListener(MongoCommandObservation.LISTENER).build();
            try (var reader = MongoClients.create(settings)) {
                reader.getDatabase(db.getName()).runCommand(new Document("ping", 1));
                var store = new MongoConfigurationArtifactStore(reader, reader.getDatabase(db.getName()),
                        new SourceConfigCipher(new byte[32]));
                for (String id : List.of("src", "missing")) {
                    try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                        assertThat(store.get(id)).isEqualTo("src".equals(id) ? Optional.of(source) : Optional.empty());
                        var receipt = diagnostics.snapshot();
                        assertThat(receipt).containsEntry("complete", true);
                        assertThat(((Number) ((Map<?, ?>) receipt.get("mongo")).get("started")).intValue())
                                .as("snapshot sessions omit read-only transaction completion")
                                .isEqualTo(MongoReadBudget.supportsSnapshotReads(reader) ? 2 : 3);
                    }
                }
            }
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {8, 12})
    void pointReadsRetainTransactionSnapshotsForOlderPeers(int wireVersion) {
        withStore((unused, db, codec) -> {
            var source = new SourceResource("src", null, "mongodb", Map.of("uri", "mongodb://localhost/db"),
                    null, null, null, null);
            SystemCollections.SOURCES.on(db).insertOne(codec.encode(source));
            SystemCollections.SERVE_DEFINITIONS.on(db).insertOne(codec.encode(serve("unrelated")));
            var commands = new ArrayList<String>();
            var settings = com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(mongo.getReplicaSetUrl()))
                    .addCommandListener(new com.mongodb.event.CommandListener() {
                        @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                            commands.add(event.getCommandName());
                        }
                    }).build();
            try (var reader = MongoClients.create(settings)) {
                reader.getDatabase(db.getName()).runCommand(new Document("ping", 1));
                var server = mock(com.mongodb.connection.ServerDescription.class);
                when(server.getMaxWireVersion()).thenReturn(wireVersion);
                var topology = mock(com.mongodb.connection.ClusterDescription.class);
                when(topology.getType()).thenReturn(com.mongodb.connection.ClusterType.REPLICA_SET);
                when(topology.getServerDescriptions()).thenReturn(List.of(server));
                var older = (MongoClient) java.lang.reflect.Proxy.newProxyInstance(MongoClient.class.getClassLoader(),
                        new Class<?>[] {MongoClient.class}, (proxy, method, args) -> {
                            if (method.getName().equals("getClusterDescription")) return topology;
                            try { return method.invoke(reader, args); }
                            catch (java.lang.reflect.InvocationTargetException failure) { throw failure.getCause(); }
                        });
                var store = new MongoConfigurationArtifactStore(older, reader.getDatabase(db.getName()),
                        new SourceConfigCipher(new byte[32]));
                commands.clear();
                assertThat(store.get("src")).contains(source);
                assertThat(commands).hasSize(wireVersion < 9 ? 6 : 3);
                assertThat(commands.stream().filter("commitTransaction"::equals)).hasSize(1);
            }
        });
    }

    @Test void pointReadsRestartTheWholeSnapshotAfterATransientFailure() {
        withStore((unused, db, codec) -> {
            var original = new SourceResource("src", null, "mongodb", Map.of("uri", "mongodb://localhost/before"),
                    null, null, null, null);
            var changed = new SourceResource("src", null, "mongodb", Map.of("uri", "mongodb://localhost/after"),
                    null, null, null, null);
            SystemCollections.SOURCES.on(db).insertOne(codec.encode(original));
            SystemCollections.SERVE_DEFINITIONS.on(db).insertOne(codec.encode(serve("unrelated")));
            String app = "point-retry-" + UUID.randomUUID();
            var armed = new java.util.concurrent.atomic.AtomicBoolean(true);
            var aggregates = new java.util.concurrent.atomic.AtomicInteger();
            var failures = new java.util.concurrent.atomic.AtomicInteger();
            var settings = com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(mongo.getReplicaSetUrl())).applicationName(app)
                    .addCommandListener(new com.mongodb.event.CommandListener() {
                        @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                            if (event.getCommandName().equals("aggregate")) aggregates.incrementAndGet();
                            if (event.getCommandName().equals("find") && armed.compareAndSet(true, false))
                                SystemCollections.SOURCES.on(db).replaceOne(new Document("_id", "src"), codec.encode(changed));
                        }
                        @Override public void commandFailed(com.mongodb.event.CommandFailedEvent event) { failures.incrementAndGet(); }
                    }).build();
            try (var reader = MongoClients.create(settings)) {
                reader.getDatabase(db.getName()).runCommand(new Document("ping", 1));
                var store = new MongoConfigurationArtifactStore(reader, reader.getDatabase(db.getName()),
                        new SourceConfigCipher(new byte[32]));
                client.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                        .append("mode", new Document("times", 1)).append("data", new Document("failCommands", List.of("find"))
                                .append("appName", app).append("errorCode", 251)
                                .append("errorLabels", List.of("TransientTransactionError"))));
                try {
                    assertThat(store.get("src")).contains(changed);
                    assertThat(aggregates.get()).as("the Source read restarts after the foreign-kind failure").isEqualTo(2);
                    assertThat(failures.get()).isEqualTo(1);
                    assertThat(armed.get()).isFalse();
                } finally {
                    client.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                }
            }
        });
    }

    @Test void pointReadsRetainLargeSourceBodiesAndTheFullyPopulatedBudget() {
        withStore((unused, db, codec) -> {
            Resource source = new SourceResource("src", null, "mongodb", Map.of("uri", "mongodb://localhost/db"),
                    null, null, null, null);
            SystemCollections.SOURCES.on(db).insertOne(codec.encode(source));
            SystemCollections.PIPELINES.on(db).insertOne(codec.encode(parser.parse(
                    "version: tapstate/v1\nkind: pipeline\nid: flow\nsource: src\n")));
            SystemCollections.TRANSFORM_DEFINITIONS.on(db).insertOne(codec.encode(parser.parse(
                    "version: tapstate/v1\nkind: transform\nid: filter_def\ntype: filter\nexpr: \"true\"\n")));
            SystemCollections.VIEW_DEFINITIONS.on(db).insertOne(codec.encode(parser.parse(
                    "version: tapstate/v1\nkind: view\nid: view_def\nprimary_key: id\n")));
            SystemCollections.SERVE_DEFINITIONS.on(db).insertOne(codec.encode(serve("serve_def")));
            var settings = com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(mongo.getReplicaSetUrl()))
                    .addCommandListener(MongoCommandObservation.LISTENER).build();
            try (var reader = MongoClients.create(settings)) {
                reader.getDatabase(db.getName()).runCommand(new Document("ping", 1));
                var store = new MongoConfigurationArtifactStore(reader, reader.getDatabase(db.getName()),
                        new SourceConfigCipher(new byte[32]));
                try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                    assertThat(store.get("src")).contains(source);
                    assertThat(((Number) ((Map<?, ?>) diagnostics.snapshot().get("mongo")).get("started")).intValue())
                            .as("fully populated kinds retain five reads with a snapshot session")
                            .isEqualTo(MongoReadBudget.supportsSnapshotReads(reader) ? 5 : 6);
                }
                Resource large = new SourceResource("src", null, "mongodb",
                        Map.of("uri", "mongodb://localhost/db", "padding", "x".repeat(80 * 1024)),
                        null, null, null, null);
                SystemCollections.SOURCES.on(db).replaceOne(new Document("_id", "src"), codec.encode(large));
                try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                    assertThat(store.get("src")).contains(large);
                    var receipt = diagnostics.snapshot();
                    assertThat(receipt).containsEntry("complete", true);
                    assertThat(((Number) ((Map<?, ?>) receipt.get("mongo")).get("started")).intValue())
                            .as("an oversized Source uses one same-snapshot fallback read")
                            .isEqualTo(MongoReadBudget.supportsSnapshotReads(reader) ? 6 : 7);
                }
            }
        });
    }

    @Test void mongoRetainsExistingCollectionLocalCollationResults() throws Exception {
        MongoDatabase db=client.getDatabase("readable_collation_"+UUID.randomUUID().toString().replace("-",""));
        try {
            db.createCollection(SystemCollections.VIEW_DEFINITIONS.collectionName(),new com.mongodb.client.model.CreateCollectionOptions()
                .collation(com.mongodb.client.model.Collation.builder().locale("en")
                    .collationStrength(com.mongodb.client.model.CollationStrength.SECONDARY).build()));
            var cipher=new SourceConfigCipher(new byte[32]);var codec=new EncryptedArtifactCodec(cipher);
            Resource view=parser.parse("version: tapstate/v1\nkind: view\nid: Alias\nprimary_key: id\n");
            Resource serve=serve("alias");
            SystemCollections.VIEW_DEFINITIONS.on(db).insertOne(codec.encode(view));
            SystemCollections.SERVE_DEFINITIONS.on(db).insertOne(codec.encode(serve));
            var store=new MongoConfigurationArtifactStore(client,db,cipher);
            var existing=baseline(store);
            assertThat(existing).as("unchanged helper behavior under collection-local collation").containsExactly(view);
            assertThat(store.listReadable()).as("optimized typed list must preserve existing collation results").containsExactlyElementsOf(existing);
            assertThat(store.readableInventory().exactLookupIds()).containsExactly("Alias");
        } finally {db.drop();}
    }
    @Test void mongoRetainsNumericCollectionCollation() throws Exception {
        MongoDatabase db=client.getDatabase("readable_numeric_"+UUID.randomUUID().toString().replace("-",""));
        try {
            db.createCollection(SystemCollections.VIEW_DEFINITIONS.collectionName(),new com.mongodb.client.model.CreateCollectionOptions()
                .collation(com.mongodb.client.model.Collation.builder().locale("en").numericOrdering(true).build()));
            var cipher=new SourceConfigCipher(new byte[32]);var codec=new EncryptedArtifactCodec(cipher);
            Resource view=parser.parse("version: tapstate/v1\nkind: view\nid: item02\nprimary_key: id\n");
            SystemCollections.VIEW_DEFINITIONS.on(db).insertOne(codec.encode(view));
            var store=new MongoConfigurationArtifactStore(client,db,cipher);
            SystemCollections.SERVE_DEFINITIONS.on(db).insertOne(
                    new Document("_id", "unreadable").append("kind", "serve").append("body", "corrupt"));
            assertThat(store.readableInventory().resources()).containsExactly(view);
            SystemCollections.SERVE_DEFINITIONS.on(db).insertOne(codec.encode(serve("item2")));
            var existing=baseline(store);
            assertThat(existing).containsExactly(view);
            assertThat(store.listReadable()).containsExactlyElementsOf(existing);
            assertThat(store.readableInventory().exactLookupIds()).containsExactly("item02");
        } finally {db.drop();}
    }

    @Test void smallInventorySharesOneSnapshotAndKeepsTheOriginalKindAndRowOrder() {
        withStore((unused, db, codec) -> {
            Resource source = new SourceResource("src", null, "mongodb", Map.of(), null, null, null, null);
            var last = serve("last");
            var first = serve("first");
            SystemCollections.SOURCES.on(db).insertOne(codec.encode(source));
            SystemCollections.SERVE_DEFINITIONS.on(db).insertMany(List.of(codec.encode(last), codec.encode(first)));
            var settings = com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(mongo.getReplicaSetUrl()))
                    .addCommandListener(MongoCommandObservation.LISTENER).build();
            try (var reader = MongoClients.create(settings)) {
                reader.getDatabase(db.getName()).runCommand(new Document("ping", 1));
                var store = new MongoConfigurationArtifactStore(reader, reader.getDatabase(db.getName()), new SourceConfigCipher(new byte[32]));
                try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                    var inventory = store.readableInventory();
                    assertThat(inventory.resources()).containsExactly(source, last, first);
                    assertThat(inventory.exactLookupIds()).containsExactlyInAnyOrder("src", "last", "first");
                    var groups = (List<?>) diagnostics.snapshot().get("mongo_groups");
                    assertThat(commands(groups, "find")).isEqualTo(MongoReadBudget.supportsSnapshotReads(reader) ? 0 : 5);
                    assertThat(commands(groups, "aggregate")).isEqualTo(MongoReadBudget.supportsSnapshotReads(reader) ? 3 : 2);
                    assertThat(commands(groups, "commitTransaction")).isEqualTo(MongoReadBudget.supportsSnapshotReads(reader) ? 0 : 1);
                    assertThat(diagnostics.snapshot()).containsEntry("complete", true);
                }
            }
        });
    }

    @Test void anOversizedInventorySliceRetainsTheCompleteOtherSlices() {
        withStore((unused, db, codec) -> {
            Resource source = new SourceResource("src", null, "mongodb",
                    Map.of("uri", "mongodb://localhost/db", "padding", "x".repeat(80 * 1024)), null, null, null, null);
            Resource sink = serve("sink");
            SystemCollections.SOURCES.on(db).insertOne(codec.encode(source));
            SystemCollections.SERVE_DEFINITIONS.on(db).insertOne(codec.encode(sink));
            var settings = com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(mongo.getReplicaSetUrl()))
                    .addCommandListener(MongoCommandObservation.LISTENER).build();
            try (var reader = MongoClients.create(settings)) {
                reader.getDatabase(db.getName()).runCommand(new Document("ping", 1));
                var store = new MongoConfigurationArtifactStore(reader, reader.getDatabase(db.getName()), new SourceConfigCipher(new byte[32]));
                try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                    assertThat(store.readableInventory().resources()).containsExactly(source, sink);
                    var groups = (List<?>) diagnostics.snapshot().get("mongo_groups");
                    assertThat(commands(groups, "find")).as("only the oversized Source slice falls back on snapshot-capable stores").isEqualTo(MongoReadBudget.supportsSnapshotReads(reader) ? 1 : 5);
                    assertThat(commands(groups, "aggregate")).isEqualTo(MongoReadBudget.supportsSnapshotReads(reader) ? 3 : 2);
                    assertThat(commands(groups, "commitTransaction")).isEqualTo(MongoReadBudget.supportsSnapshotReads(reader) ? 0 : 1);
                    assertThat(diagnostics.snapshot()).containsEntry("complete", true);
                }
            }
        });
    }

    @Test void fullInventoryUsesBoundedBatchesAndKeepsScanOrder() {
        withStore((unused, db, codec) -> {
            Resource source = new SourceResource("src", null, "mongodb", Map.of(), null, null, null, null);
            SystemCollections.SOURCES.on(db).insertOne(codec.encode(source));
            var serves = java.util.stream.IntStream.range(0, 70).mapToObj(i -> serve("sink-" + i)).toList();
            SystemCollections.SERVE_DEFINITIONS.on(db).insertMany(serves.stream().map(codec::encode).toList());
            var settings = com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(mongo.getReplicaSetUrl()))
                    .addCommandListener(MongoCommandObservation.LISTENER).build();
            try (var reader = MongoClients.create(settings)) {
                reader.getDatabase(db.getName()).runCommand(new Document("ping", 1));
                boolean snapshots = MongoReadBudget.supportsSnapshotReads(reader);
                try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                    var store = new MongoConfigurationArtifactStore(reader, reader.getDatabase(db.getName()), new SourceConfigCipher(new byte[32]));
                    var inventory = store.readableInventory();
                    var expected = new ArrayList<Resource>();
                    expected.add(source);
                    expected.addAll(serves);
                    assertThat(inventory.resources()).containsExactlyElementsOf(expected);
                    assertThat(inventory.exactLookupIds()).containsExactlyInAnyOrderElementsOf(
                            expected.stream().map(Resource::id).toList());
                    assertThat(diagnostics.snapshot()).containsEntry("complete", true);
                    var groups = (List<?>) diagnostics.snapshot().get("mongo_groups");
                    assertThat(commands(groups, "find")).as("only the overflowing Serve slice needs a separate scan on snapshot-capable stores").isEqualTo(snapshots ? 1 : 5);
                    assertThat(commands(groups, "aggregate")).as("two identity batches in each populated collection and an optional slice capture").isEqualTo(snapshots ? 5 : 4);
                }
            }
        });
    }

    @Test void aliasAcrossBatchesFallsBackToCollectionLocalPointLookups() throws Exception {
        withStore((store, db, codec) -> {
            db.createCollection(SystemCollections.VIEW_DEFINITIONS.collectionName(), new com.mongodb.client.model.CreateCollectionOptions()
                    .collation(com.mongodb.client.model.Collation.builder().locale("en")
                            .collationStrength(com.mongodb.client.model.CollationStrength.SECONDARY).build()));
            Resource view = parser.parse("version: tapstate/v1\nkind: view\nid: Alias\nprimary_key: id\n");
            SystemCollections.VIEW_DEFINITIONS.on(db).insertOne(codec.encode(view));
            var serves = java.util.stream.IntStream.range(0, 64).mapToObj(i -> serve("sink-" + i)).toList();
            SystemCollections.SERVE_DEFINITIONS.on(db).insertMany(serves.stream().map(codec::encode).toList());
            SystemCollections.SERVE_DEFINITIONS.on(db).insertOne(codec.encode(serve("alias")));
            var inventory = store.readableInventory();
            assertThat(inventory.resources()).containsExactlyElementsOf(baseline(store));
            assertThat(inventory.exactLookupIds()).hasSize(65).contains("Alias").doesNotContain("alias");
        });
    }

    private static long commands(List<?> groups, String command) {
        return groups.stream().map(Map.class::cast).filter(group -> command.equals(group.get("command")))
                .mapToLong(group -> ((Number) group.get("started")).longValue()).sum();
    }

    @Test void draftSliceReadsOnlyItsDependenciesAndFallsBackForCollatedAliases() {
        withStore((store, db, codec) -> {
            db.createCollection(SystemCollections.SOURCES.collectionName(),
                    new com.mongodb.client.model.CreateCollectionOptions().collation(
                            com.mongodb.client.model.Collation.builder().locale("en")
                                    .collationStrength(com.mongodb.client.model.CollationStrength.SECONDARY).build()));
            Resource source = new SourceResource("orders", null, "mongodb", Map.of("uri", "mongodb://localhost/db"),
                    null, null, null, null);
            SystemCollections.SOURCES.on(db).insertOne(codec.encode(source));
            SystemCollections.SERVE_DEFINITIONS.on(db).insertOne(codec.encode(serve("unrelated")));
            var exact = (PipelineResource) parser.parse("version: tapstate/v1\nkind: pipeline\nid: draft\nsource: [orders]\n");
            var alias = (PipelineResource) parser.parse("version: tapstate/v1\nkind: pipeline\nid: draft\nsource: [Orders]\n");
            assertThat(store.draftPublicationInventory(exact)).hasValueSatisfying(inventory ->
                    assertThat(inventory.resources()).containsExactly(source));
            assertThat(store.draftPublicationInventory(alias)).isEmpty();
        });
    }
    @Test void mongoUsesHistoricalCollationAfterConcurrentCollectionRecreation() {
        withStore((unused,db,codec)->{
            db.createCollection(SystemCollections.SOURCES.collectionName());
            db.createCollection(SystemCollections.VIEW_DEFINITIONS.collectionName(),new com.mongodb.client.model.CreateCollectionOptions()
                .collation(com.mongodb.client.model.Collation.builder().locale("en")
                    .collationStrength(com.mongodb.client.model.CollationStrength.SECONDARY).build()));
            Resource view=parser.parse("version: tapstate/v1\nkind: view\nid: Alias\nprimary_key: id\n");
            var original=codec.encode(view);
            SystemCollections.VIEW_DEFINITIONS.on(db).insertOne(original);
            SystemCollections.SERVE_DEFINITIONS.on(db).insertOne(codec.encode(serve("alias")));
            var request=new java.util.concurrent.atomic.AtomicInteger(-1);var armed=new java.util.concurrent.atomic.AtomicBoolean(true);
            var recreated=new java.util.concurrent.atomic.AtomicBoolean();
            var captureCommand=new java.util.concurrent.atomic.AtomicReference<String>();
            var listener=new com.mongodb.event.CommandListener(){
                public void commandStarted(com.mongodb.event.CommandStartedEvent e){
                    if(!e.getDatabaseName().equals(db.getName()))return;
                    boolean sourceFind=e.getCommandName().equals("find")
                            && e.getCommand().getString("find").getValue().equals(SystemCollections.SOURCES.collectionName());
                    boolean sourceCapture=e.getCommandName().equals("aggregate")
                            && e.getCommand().getString("aggregate").getValue().equals(SystemCollections.SOURCES.collectionName())
                            && e.getCommand().getArray("pipeline").getValues().stream()
                                    .anyMatch(stage->stage.isDocument() && stage.asDocument().containsKey("$facet"));
                    if((sourceFind || sourceCapture) && armed.compareAndSet(true,false)){
                        captureCommand.set(e.getCommandName());request.set(e.getRequestId());
                    }
                }
                public void commandSucceeded(com.mongodb.event.CommandSucceededEvent e){
                    if(e.getRequestId()!=request.get())return;
                    SystemCollections.VIEW_DEFINITIONS.on(db).drop();
                    db.createCollection(SystemCollections.VIEW_DEFINITIONS.collectionName());
                    SystemCollections.VIEW_DEFINITIONS.on(db).insertOne(original);
                    recreated.set(true);
                }
            };
            var settings=com.mongodb.MongoClientSettings.builder().applyConnectionString(new com.mongodb.ConnectionString(mongo.getReplicaSetUrl())).addCommandListener(listener).build();
            try(var reader=MongoClients.create(settings)){
                reader.getDatabase(db.getName()).runCommand(new Document("ping",1));
                boolean snapshots=MongoReadBudget.supportsSnapshotReads(reader);
                var store=new MongoConfigurationArtifactStore(reader,reader.getDatabase(db.getName()),new SourceConfigCipher(new byte[32]));
                assertThat(store.listReadable()).containsExactly(view);
                assertThat(captureCommand.get()).isEqualTo(snapshots ? "aggregate" : "find");
            }
            assertThat(armed.get()).isFalse();
            assertThat(recreated.get()).isTrue();
            assertThat(SystemCollections.VIEW_DEFINITIONS.on(db).find(new Document("_id","alias")).first()).isNull();
        });
    }
    @Test void mongoRejectsDuplicateIdentityBeforeToleratingAnyBody() {
        withStore((store,db,codec)->{
            SystemCollections.SERVE_DEFINITIONS.on(db).insertOne(codec.encode(serve("same")));
            SystemCollections.VIEW_DEFINITIONS.on(db).insertOne(new Document("_id","same").append("kind","view").append("body","corrupt"));
            assertThatThrownBy(store::listReadable).isInstanceOfSatisfying(TapstateException.class,e->{assertThat(e.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);assertThat(e.args().get("field")).isEqualTo("identity");});
        });
    }
    @Test void mongoRejectsWrongPhysicalKind() {
        withStore((store,db,codec)->{
            SystemCollections.SERVE_DEFINITIONS.on(db).insertOne(new Document("_id","bad").append("kind","pipeline").append("body","corrupt"));
            assertThatThrownBy(store::listReadable).isInstanceOfSatisfying(TapstateException.class,e->{assertThat(e.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);assertThat(e.args().get("field")).isEqualTo("kind");});
        });
    }
    private static List<Resource> baseline(ArtifactStore store) {
        var result = new ArrayList<Resource>();
        for (var row : store.listStored()) if (row.readable()) {
            try { store.get(row.id()).ifPresent(result::add); }
            catch (TapstateException failure) { if (failure.code() != IoError.DOCUMENT_UNREADABLE) throw failure; }
        }
        return List.copyOf(result);
    }
    void withStore(Scenario scenario) {
        MongoDatabase db=client.getDatabase("readable_contract_"+UUID.randomUUID().toString().replace("-",""));
        try {var cipher=new SourceConfigCipher(new byte[32]);scenario.run(new MongoConfigurationArtifactStore(client,db,cipher),db,new EncryptedArtifactCodec(cipher));}
        finally {db.drop();}
    }
    interface Scenario {void run(MongoConfigurationArtifactStore store,MongoDatabase db,EncryptedArtifactCodec codec);}
}
