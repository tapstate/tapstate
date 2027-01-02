package io.tapstate.adapters.mongostore;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.ArtifactMutation;
import io.tapstate.spi.store.ArtifactWrite;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftMutation;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineLayout;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.Base64;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real replica-set witnesses for the split configuration resource and revision transaction. */
@RequiresDocker
class MongoConfigurationArtifactStoreIT {
    @Container
    private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");
    private static final DslParser PARSER = new DslParser();

    @Test
    void retrySettingsRejectLossyDurationsBeforeWriting() {
        withConfigurationStore((ignored, database) -> {
            var store = new MongoRetrySettingsStore(database, "retry-cluster", () -> {});
            var defaults = io.tapstate.spi.store.RetrySettingsStore.DEFAULT;
            var original = store.replace(0, defaults, Map.of()).orElseThrow();
            var unrepresentable = Duration.ofNanos(1);
            var fractionalMillis = Duration.ofMillis(2).plusNanos(1);
            var intervals = new io.tapstate.core.common.RetryPolicy(true, unrepresentable, defaults.maxDuration());
            var maxima = new io.tapstate.core.common.RetryPolicy(true, defaults.interval(), fractionalMillis);
            var intervalOverride = new io.tapstate.spi.store.RetrySettingsStore.OperationOverride(null, fractionalMillis, null);
            var durationOverride = new io.tapstate.spi.store.RetrySettingsStore.OperationOverride(null, null, unrepresentable);

            assertThatThrownBy(() -> store.replace(1, intervals, Map.of())).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> store.replace(1, maxima, Map.of())).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> store.replace(1, defaults, Map.of("stream-read", intervalOverride)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> store.replace(1, defaults, Map.of("snapshot-read", durationOverride)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(new MongoRetrySettingsStore(database, "retry-cluster", () -> {}).read()).isEqualTo(original);
        });
    }

    @Test
    void clusterRetrySettingsKeepAnAtomicRevisionAndInheritIndividualOverrides() {
        withConfigurationStore((ignored, database) -> {
            var store = new MongoRetrySettingsStore(database, "retry-cluster", () -> {});
            var defaults = io.tapstate.spi.store.RetrySettingsStore.DEFAULT;
            assertThat(store.read().revision()).isZero();
            assertThat(store.read().policy("snapshot-read")).isEqualTo(defaults);
            var overrides = Map.of("snapshot-read",
                    new io.tapstate.spi.store.RetrySettingsStore.OperationOverride(false, null, Duration.ofHours(4)));
            var version = store.replace(0, defaults, overrides).orElseThrow();
            assertThat(version.revision()).isEqualTo(1);
            assertThat(store.replace(0, defaults, Map.of())).isEmpty();
            var reopened = new MongoRetrySettingsStore(database, "retry-cluster", () -> {}).read();
            assertThat(reopened).isEqualTo(version);
            assertThat(reopened.policy("snapshot-read").enabled()).isFalse();
            assertThat(reopened.policy("snapshot-read").interval()).isEqualTo(defaults.interval());
            assertThat(reopened.policy("snapshot-read").maxDuration()).isEqualTo(Duration.ofHours(4));
            assertThat(reopened.policy("stream-read")).isEqualTo(defaults);
            var disabled = store.replace(1, defaults.disabled(), Map.of("stream-read",
                    new io.tapstate.spi.store.RetrySettingsStore.OperationOverride(true, null, null))).orElseThrow();
            assertThat(disabled.policy("stream-read").enabled()).isFalse();
            var documents = SystemCollections.CONFIG_RETRY_SETTINGS.on(database);
            assertThat(documents.countDocuments()).isEqualTo(1);
            var saved = documents.find().first();
            assertThat(saved).isNotNull();
            for (var malformed : List.of(new Document(saved).append("clusterId", "different-cluster"),
                    new Document(saved).append("formatVersion", 2),
                    new Document(saved).append("revision", 0L),
                    new Document(saved).append("defaults", new Document("intervalMillis", 10L)),
                    new Document(saved).append("operations", new Document("snapshot-read", new Document("enabled", "no"))),
                    new Document(saved).append("operations", new Document("unknown", new Document("enabled", false))),
                    new Document(saved).append("operations", new Document("snapshot-read", new Document("typo", false))))) {
                documents.replaceOne(new Document("_id", "cluster"), malformed);
                assertThatThrownBy(store::read).isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            }
        });
    }

    @Test
    void reusableAuthoringDefinitionsRetainTheirExistingStoreContract() {
        List<Resource> definitions = List.of(
                PARSER.parse("version: tapstate/v1\nkind: transform\nid: reusable_filter\ntype: filter\nexpr: \"true\"\n"),
                PARSER.parse("version: tapstate/v1\nkind: view\nid: reusable_view\nprimary_key: id\n"),
                PARSER.parse("version: tapstate/v1\nkind: serve\nid: reusable_serve\n"));
        withStore((store, database) -> {
            List<String> unsupported = new java.util.ArrayList<>();
            for (Resource definition : definitions) {
                try { store.save(definition); }
                catch (IllegalArgumentException rejected) { unsupported.add(definition.kind()); }
            }
            assertThat(unsupported).as("existing reusable authoring kinds must survive the storage split").isEmpty();
            assertThat(store.list()).containsExactlyInAnyOrderElementsOf(definitions);
        });
    }

    @Test
    void fiveAuthoringKindsCommitInOneRevisionAndRemainInIndependentCollections() {
        withConfigurationStore((store, database) -> {
            var objects = List.of(source("src", "secret-sentinel"), pipeline("flow"), definition("transform", "filter_def"),
                    definition("view", "view_def"), definition("serve", "serve_def"));
            store.saveAll(objects);
            assertThat(revision(database)).isEqualTo(1);
            assertThat(store.list()).containsExactlyInAnyOrderElementsOf(objects);
            for (Resource resource : objects) {
                assertThat(store.get(resource.id())).contains(resource);
                assertThat(store.listStored(resource.kind())).singleElement().satisfies(row -> {
                    assertThat(row.id()).isEqualTo(resource.id());
                    assertThat(row.contentHash()).isEqualTo(CanonicalHash.of(resource));
                    assertThat(row.readable()).isTrue();
                });
            }
            for (var table : List.of(SystemCollections.TRANSFORM_DEFINITIONS, SystemCollections.VIEW_DEFINITIONS, SystemCollections.SERVE_DEFINITIONS)) {
                assertThat(table.on(database).countDocuments()).isEqualTo(1);
            }
            assertThat(SystemCollections.SOURCES.on(database).find().first().toJson()).doesNotContain("secret-sentinel");
            assertThat(database.listCollectionNames().into(new java.util.ArrayList<>()))
                    .doesNotContain("artifacts", "operator_state", "srs_meta");
        });
    }

    @Test
    void runtimeStartReadsOnlyItsDependenciesAndBindingInOneSnapshot() {
        withBound((domain, database) -> {
            var input = source("src", "input-secret");
            var target = source("target", "target-secret");
            var flow = PARSER.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: src
                    serve: {from: src.orders, sync: [{id: output, source: target}]}
                    """);
            var unrelated = definition("view", "unrelated");
            domain.artifacts().saveAll(List.of(input, target, flow, unrelated));
            var key = SystemCollections.CLUSTER_KEYS.on(database).find().first().getString("material");
            var commands = new java.util.ArrayList<String>();
            var settings = com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(MONGO.getReplicaSetUrl()))
                    .addCommandListener(new com.mongodb.event.CommandListener() {
                        @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                            commands.add(event.getCommandName());
                        }
                    }).build();
            try (var client = MongoClients.create(settings)) {
                var store = new MongoConfigurationArtifactStore(client, client.getDatabase(database.getName()),
                        new SourceConfigCipher(Base64.getUrlDecoder().decode(key)));
                assertThat(store.list()).contains(flow, input, target, unrelated);
                assertThat(store.managedDefaultSourceId()).contains("views");
                int previous = commands.size();
                commands.clear();
                var captured = store.runtimeStartInventory("flow").orElseThrow();
                assertThat(captured.managedDefaultSourceId()).contains("views");
                assertThat(captured.resources()).containsExactlyInAnyOrder(flow, input, target);
                assertThat(commands.stream().filter("commitTransaction"::equals)).hasSize(1);
                assertThat(commands).hasSize(5).doesNotContain("listCollections", "listIndexes");
                System.out.printf("Runtime CONFIG snapshot Mongo commands %d -> %d%n", previous, commands.size());

                var serve = PARSER.parse("version: tapstate/v1\nkind: serve\nid: reusable\nsync: [{id: output, source: target}]\n");
                var referenced = servedPipeline("referenced");
                domain.artifacts().saveAll(List.of(serve, referenced));
                assertThat(store.runtimeStartInventory("referenced").orElseThrow().resources())
                        .containsExactlyInAnyOrder(referenced, input, target, serve);
            }
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"admitted", "captured-start"})
    void positiveConfigurationHelpersRejectAnExtraRecoveryRecord(String entry) {
        withBound((domain, database) -> {
            var input=source("src","input");
            var flow=(io.tapstate.core.model.PipelineResource)PARSER.parse("version: tapstate/v1\nkind: pipeline\nid: flow\nsource: src\n");
            domain.artifacts().saveAll(List.of(input,flow));
            var original=SystemCollections.STORAGE_RECOVERY.on(database).find().first();
            SystemCollections.STORAGE_RECOVERY.on(database).insertOne(new Document("_id","unexpected"));
            String material=SystemCollections.CLUSTER_KEYS.on(database).find().first().getString("material");
            var ciphers=SourceConfigCipherProvider.fixed(new SourceConfigCipher(Base64.getUrlDecoder().decode(material)));
            try(var client=MongoClients.create(MONGO.getReplicaSetUrl());var session=client.startSession()) {
                var selected=client.getDatabase(database.getName());var bindings=new MongoStorageBindingStore(client,selected,ciphers);
                assertThatThrownBy(()->session.withTransaction(()->bindings.cachePreparationForTransaction(session)))
                        .isInstanceOfSatisfying(TapstateException.class,error->assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
                var captured=new MongoConfigurationArtifactStore(client,selected,ciphers);
                if(entry.equals("admitted")) assertThatThrownBy(()->session.withTransaction(()->bindings.admittedCachePreparation(session)))
                        .isInstanceOfSatisfying(TapstateException.class,error->{
                            assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                            assertThat(error.args()).containsEntry("id","storage-recovery").containsEntry("field","cache-identity");
                        });
                else assertThat(captured.capturedStartInventory(flow,new io.tapstate.spi.store.CacheBusinessScope(
                        "cluster-a",1,original.getString("cacheIncarnation")))).isEmpty();
            }
        });
    }

    @Test void runtimeStartInventoryRejectsAnExtraRecoveryRecord() {
        withBound((domain,database)->{
            var input=source("src","input");
            var flow=PARSER.parse("version: tapstate/v1\nkind: pipeline\nid: flow\nsource: src\n");
            domain.artifacts().saveAll(List.of(input,flow));
            SystemCollections.STORAGE_RECOVERY.on(database).insertOne(new Document("_id","unexpected"));
            assertThatThrownBy(()->domain.artifacts().runtimeStartInventory("flow"))
                    .isInstanceOfSatisfying(TapstateException.class,error->{
                        assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(error.args()).containsEntry("id","storage-recovery").containsEntry("field","cache-identity");
                    });
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings={"large-identity","large-pipeline","large-binding","large-setup","large-recovery","large-source","large-global",
            "missing-pipeline","missing-pipeline-bad-binding","missing-binding","bad-pipeline-hash","bad-binding-hash","bad-recovery","wrong-scope","bad-pipeline-and-recovery",
            "foreign-kind-collision","foreign-pipeline-id","foreign-pipeline-id-bad-hash","reordered-global-id","huge-extra-recovery-id"})
    void runtimeInventoryRetainsTheLegacyAuditAndFallbackForDamagedOrUnboundedFacts(String change) {
        withBound((domain,database)->{
            var input=source("src","input");var flow=PARSER.parse("version: tapstate/v1\nkind: pipeline\nid: flow\nsource: src\n");
            domain.artifacts().saveAll(List.of(input,flow));
            var root=new Document("_id","cluster");
            var globalId=new Document("bindingVersion",1L).append("namespace","pdk.global-state");
            var pipelines=SystemCollections.PIPELINES.on(database);var binding=SystemCollections.STORAGE_BINDING.on(database);
            var recovery=SystemCollections.STORAGE_RECOVERY.on(database);
            if(change.startsWith("large-")) {
                var table=switch(change){
                    case "large-identity"->SystemCollections.CONFIG_CLUSTER_IDENTITY;case "large-pipeline"->SystemCollections.PIPELINES;
                    case "large-binding"->SystemCollections.STORAGE_BINDING;case "large-setup"->SystemCollections.STORAGE_SETUP;
                    case "large-recovery"->SystemCollections.STORAGE_RECOVERY;case "large-source"->SystemCollections.SOURCES;
                    case "large-global"->SystemCollections.PDK_NOTE_SCOPES;default->throw new AssertionError(change);
                };
                Object id=change.equals("large-pipeline")?"flow":change.equals("large-source")?"views":change.equals("large-global")?globalId:"cluster";
                table.on(database).updateOne(new Document("_id",id),new Document("$set",new Document("padding","x".repeat(80*1024))));
            } else switch(change) {
                case "missing-pipeline" -> pipelines.deleteOne(new Document("_id","flow"));
                case "missing-pipeline-bad-binding" -> {pipelines.deleteOne(new Document("_id","flow"));binding.updateOne(root,new Document("$set",new Document("candidateHash","broken")));}
                case "missing-binding" -> binding.deleteOne(root);
                case "bad-pipeline-hash" -> pipelines.updateOne(new Document("_id","flow"),new Document("$set",new Document("contentHash","broken")));
                case "bad-binding-hash" -> binding.updateOne(root,new Document("$set",new Document("candidateHash","broken")));
                case "bad-recovery" -> recovery.updateOne(root,new Document("$set",new Document("formatVersion",2)));
                case "wrong-scope" -> recovery.updateOne(root,new Document("$set",new Document("clusterId","other")));
                case "bad-pipeline-and-recovery" -> {pipelines.updateOne(new Document("_id","flow"),new Document("$set",new Document("contentHash","broken")));recovery.updateOne(root,new Document("$set",new Document("formatVersion",2)));}
                case "foreign-kind-collision" -> {
                    var table=SystemCollections.TRANSFORM_DEFINITIONS.on(database);String name=table.getNamespace().getCollectionName();table.drop();
                    database.createCollection(name,new com.mongodb.client.model.CreateCollectionOptions().collation(com.mongodb.client.model.Collation.builder().locale("en").collationStrength(com.mongodb.client.model.CollationStrength.SECONDARY).build()));
                    table.insertOne(new Document("_id","VIEWS"));
                }
                case "foreign-pipeline-id","foreign-pipeline-id-bad-hash" -> {
                    var row=pipelines.find().first();pipelines.drop();database.createCollection(SystemCollections.PIPELINES.collectionName(),new com.mongodb.client.model.CreateCollectionOptions().collation(
                            com.mongodb.client.model.Collation.builder().locale("en").collationStrength(com.mongodb.client.model.CollationStrength.SECONDARY).build()));
                    row.put("_id","FLOW");if(change.endsWith("bad-hash"))row.put("contentHash","broken");pipelines.insertOne(row);
                }
                case "reordered-global-id" -> {
                    var notes=SystemCollections.PDK_NOTE_SCOPES.on(database);var row=notes.find(new Document("_id",globalId)).first();notes.deleteOne(new Document("_id",globalId));
                    row.put("_id",new Document("namespace","pdk.global-state").append("bindingVersion",1L));notes.insertOne(row);
                }
                case "huge-extra-recovery-id" -> recovery.insertOne(new Document("_id",new Document("large","x".repeat(80*1024))));
                default -> throw new AssertionError(change);
            }
            try(var client=MongoClients.create(MONGO.getReplicaSetUrl())) {
                client.getDatabase("admin").runCommand(new Document("ping",1));
                var cipher=new SourceConfigCipher(Base64.getUrlDecoder().decode(SystemCollections.CLUSTER_KEYS.on(database).find().first().getString("material")));
                var old=new MongoConfigurationArtifactStore(inventoryTopology(client,"unknown"),client.getDatabase(database.getName()),cipher);
                var current=new MongoConfigurationArtifactStore(client,client.getDatabase(database.getName()),cipher);
                var expected=inventoryOutcome(old,"flow");var actual=inventoryOutcome(current,"flow");
                assertThat(actual).as(change).isEqualTo(expected);
                if(change.startsWith("large-"))assertThat(actual.result()).as(change).isInstanceOfSatisfying(java.util.Optional.class,value->assertThat(value).isPresent());
                if(change.equals("bad-pipeline-and-recovery"))assertThat(actual.parameters()).containsEntry("id","flow").containsEntry("field","body");
            }
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings={"unknown","unknown-secondary","mixed"})
    void runtimeInventoryUsesTheOriginalPointPathForUnprovedOrMixedPeerCapabilities(String topology) {
        withBound((domain,database)->{
            var input=source("src","input");var flow=PARSER.parse("version: tapstate/v1\nkind: pipeline\nid: flow\nsource: src\n");
            domain.artifacts().saveAll(List.of(input,flow));var commands=new java.util.ArrayList<String>();
            var settings=com.mongodb.MongoClientSettings.builder().applyConnectionString(new com.mongodb.ConnectionString(MONGO.getReplicaSetUrl()))
                    .addCommandListener(new com.mongodb.event.CommandListener(){@Override public void commandStarted(com.mongodb.event.CommandStartedEvent event){commands.add(event.getCommandName());}}).build();
            try(var client=MongoClients.create(settings)) {
                client.getDatabase("admin").runCommand(new Document("ping",1));
                var cipher=new SourceConfigCipher(Base64.getUrlDecoder().decode(SystemCollections.CLUSTER_KEYS.on(database).find().first().getString("material")));
                var store=new MongoConfigurationArtifactStore(inventoryTopology(client,topology),client.getDatabase(database.getName()),cipher);
                commands.clear();assertThat(store.runtimeStartInventory("flow").orElseThrow().resources()).containsExactlyInAnyOrder(flow,input);
                assertThat(commands).doesNotContain("aggregate").contains("find","commitTransaction");
            }
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints={0,100})
    void runtimeInventoryKeepsItsFiveRoundTripSavingWithPopulatedSiblingKinds(int siblings) {
        withBound((domain,database)->{
            var input=source("src","input");var target=source("target","target");
            var flow=PARSER.parse("version: tapstate/v1\nkind: pipeline\nid: flow\nsource: src\nserve: {from: src.orders, sync: [{id: output, source: target}]}\n");
            domain.artifacts().saveAll(List.of(input,target,flow,definition("view","unrelated")));
            for(String kind:List.of("pipeline","transform","view","serve")) {
                var peers=new java.util.ArrayList<Resource>();
                for(int n=0;n<siblings;n++) peers.add(kind.equals("pipeline")?new io.tapstate.core.model.PipelineResource("peer_pipeline_"+n,null,List.of(),null,null,null,null,null):definition(kind,"peer_"+kind+"_"+n));
                if(!peers.isEmpty())domain.artifacts().saveAll(peers);
            }
            var commands=new java.util.ArrayList<String>();
            var settings=com.mongodb.MongoClientSettings.builder().applyConnectionString(new com.mongodb.ConnectionString(MONGO.getReplicaSetUrl()))
                    .addCommandListener(new com.mongodb.event.CommandListener(){@Override public void commandStarted(com.mongodb.event.CommandStartedEvent event){commands.add(event.getCommandName());}}).build();
            try(var client=MongoClients.create(settings)) {
                client.getDatabase("admin").runCommand(new Document("ping",1));var selected=client.getDatabase(database.getName());
                var cipher=new SourceConfigCipher(Base64.getUrlDecoder().decode(SystemCollections.CLUSTER_KEYS.on(database).find().first().getString("material")));
                var first=new java.util.concurrent.atomic.AtomicBoolean(true);var unsupported=inventoryTopology(client,"unknown").getClusterDescription();
                var legacy=(MongoClient)java.lang.reflect.Proxy.newProxyInstance(MongoClient.class.getClassLoader(),new Class<?>[]{MongoClient.class},(proxy,method,args)->{
                    if(method.getName().equals("getClusterDescription")&&first.compareAndSet(true,false))return unsupported;
                    try{return method.invoke(client,args);}catch(java.lang.reflect.InvocationTargetException failed){throw failed.getCause();}
                });
                var old=new MongoConfigurationArtifactStore(legacy,selected,cipher);var current=new MongoConfigurationArtifactStore(client,selected,cipher);
                commands.clear();var before=old.runtimeStartInventory("flow").orElseThrow();int oldCount=commands.size();
                assertThat(commands.stream().filter("aggregate"::equals).count()).isEqualTo(1);
                commands.clear();var after=current.runtimeStartInventory("flow").orElseThrow();int newCount=commands.size();
                assertThat(after).isEqualTo(before);assertThat(after.resources()).containsExactlyInAnyOrder(flow,input,target);
                assertThat(oldCount-newCount).isEqualTo(5);assertThat(newCount).isEqualTo(siblings==0?5:7);
                System.out.println("DAG_ROOT_BUDGET siblings_per_kind="+siblings+" original="+oldCount+" optimized="+newCount);
            }
        });
    }

    @Test void runtimeInventoryRetriesItsWholeSnapshotAndReadsTheNewPipelineRevision() {
        withBound((domain,database)->{
            var input=source("src","input");var alternate=source("alternate","other");var target=source("target","target");
            var flow=PARSER.parse("version: tapstate/v1\nkind: pipeline\nid: flow\nsource: src\nserve: {from: src.orders, sync: [{id: output, source: target}]}\n");
            var changed=PARSER.parse("version: tapstate/v1\nkind: pipeline\nid: flow\nsource: alternate\nserve: {from: alternate.orders, sync: [{id: output, source: target}]}\n");
            domain.artifacts().saveAll(List.of(input,alternate,target,flow));String app="inventory-retry-"+UUID.randomUUID();
            var first=new java.util.concurrent.atomic.AtomicBoolean(true);var commits=new java.util.concurrent.atomic.AtomicInteger();
            var failedWriter=new java.util.concurrent.atomic.AtomicReference<Throwable>();
            var settings=com.mongodb.MongoClientSettings.builder().applyConnectionString(new com.mongodb.ConnectionString(MONGO.getReplicaSetUrl())).applicationName(app)
                    .addCommandListener(new com.mongodb.event.CommandListener(){@Override public void commandStarted(com.mongodb.event.CommandStartedEvent event){
                        if(!event.getCommandName().equals("commitTransaction"))return;commits.incrementAndGet();
                        if(first.compareAndSet(true,false))try{assertThat(domain.artifacts().replace("flow",CanonicalHash.of(flow),changed)).isEqualTo(ArtifactMutation.REPLACED);}catch(Throwable failure){failedWriter.set(failure);}
                    }}).build();
            try(var client=MongoClients.create(settings);var admin=MongoClients.create(MONGO.getReplicaSetUrl())) {
                client.getDatabase("admin").runCommand(new Document("ping",1));var cipher=new SourceConfigCipher(Base64.getUrlDecoder().decode(SystemCollections.CLUSTER_KEYS.on(database).find().first().getString("material")));
                var store=new MongoConfigurationArtifactStore(client,client.getDatabase(database.getName()),cipher);
                admin.getDatabase("admin").runCommand(new Document("configureFailPoint","failCommand").append("mode",new Document("times",1)).append("data",
                        new Document("failCommands",List.of("commitTransaction")).append("appName",app).append("errorCode",251).append("errorLabels",List.of("TransientTransactionError"))));
                try {
                    var result=store.runtimeStartInventory("flow").orElseThrow();
                    assertThat(failedWriter.get()).isNull();assertThat(commits.get()).isGreaterThanOrEqualTo(2);
                    assertThat(result.resources()).containsExactlyInAnyOrder(changed,alternate,target).doesNotContain(input);
                }finally{admin.getDatabase("admin").runCommand(new Document("configureFailPoint","failCommand").append("mode","off"));}
            }
        });
    }

    private record InventoryOutcome(Object result,String error,Map<String,Object> parameters) {}
    private static InventoryOutcome inventoryOutcome(MongoConfigurationArtifactStore store,String pipeline) {
        try{return new InventoryOutcome(store.runtimeStartInventory(pipeline),null,Map.of());}
        catch(TapstateException error){return new InventoryOutcome(null,error.code().code(),new java.util.LinkedHashMap<>(error.args()));}
    }
    private static MongoClient inventoryTopology(MongoClient original,String condition) {
        var topology=org.mockito.Mockito.mock(com.mongodb.connection.ClusterDescription.class);
        org.mockito.Mockito.when(topology.getType()).thenReturn(condition.equals("unknown")?com.mongodb.connection.ClusterType.UNKNOWN:com.mongodb.connection.ClusterType.REPLICA_SET);
        var primary=org.mockito.Mockito.mock(com.mongodb.connection.ServerDescription.class);org.mockito.Mockito.when(primary.getMaxWireVersion()).thenReturn(21);
        var secondary=org.mockito.Mockito.mock(com.mongodb.connection.ServerDescription.class);org.mockito.Mockito.when(secondary.getMaxWireVersion()).thenReturn(condition.equals("mixed")?8:0);
        org.mockito.Mockito.when(topology.getServerDescriptions()).thenReturn(condition.equals("unknown")?List.of():List.of(primary,secondary));
        return (MongoClient)java.lang.reflect.Proxy.newProxyInstance(MongoClient.class.getClassLoader(),new Class<?>[]{MongoClient.class},(proxy,method,args)->{
            if(method.getName().equals("getClusterDescription"))return topology;
            try{return method.invoke(original,args);}catch(java.lang.reflect.InvocationTargetException failed){throw failed.getCause();}
        });
    }

    @Test
    void staleDefinitionDependenciesRejectTheWholeMixedConfigurationBatch() {
        withConfigurationStore((store, database) -> {
            Resource original = definition("view", "reusable");
            Resource input = source("input", "secret");
            store.saveAll(List.of(original, input));
            Resource changed = PARSER.parse("version: tapstate/v1\nkind: view\nid: reusable\nprimary_key: changed\n");
            store.replace(original.id(), CanonicalHash.of(original), changed);
            var outcome = store.writeAll(List.of(ArtifactWrite.createOnly(source("fresh", "secret"))
                    .guardedBy(Map.of(input.id(), CanonicalHash.of(input), original.id(), CanonicalHash.of(original))),
                    ArtifactWrite.createOnly(definition("serve", "new_serve"))));
            assertThat(outcome.refusedId()).isEqualTo(original.id());
            assertThat(outcome.refusal()).isEqualTo(ArtifactMutation.VERSION_CONFLICT);
            assertThat(store.get("fresh")).isEmpty();
            assertThat(store.get("new_serve")).isEmpty();
            assertThat(revision(database)).isEqualTo(2);
        });
    }

    @Test
    void aDefinitionWriteFaultRollsBackSourceAndOtherDefinitionSiblings() {
        withStore((store, database) -> {
            store.save(definition("view", "existing"));
            SystemCollections.VIEW_DEFINITIONS.on(database).createIndex(new Document("kind", 1), new IndexOptions().unique(true));
            assertThatThrownBy(() -> store.saveAll(List.of(source("fresh", "secret"), definition("transform", "new_transform"),
                    definition("view", "new_view"), definition("serve", "new_serve"))))
                    .isInstanceOf(TapstateException.class);
            assertThat(store.list()).containsExactly(definition("view", "existing"));
            assertThat(revision(database)).isEqualTo(1);
        });
    }

    @Test
    void fiveClientsRacingDifferentKindsCannotPublishTheSameGlobalId() {
        withConfigurationStore((store, database) -> {
            var candidates = List.of(source("same_id", "secret"), pipeline("same_id"), definition("transform", "same_id"),
                    definition("view", "same_id"), definition("serve", "same_id"));
            var clients = new java.util.ArrayList<MongoClient>();
            CountDownLatch ready = new CountDownLatch(candidates.size());
            CountDownLatch start = new CountDownLatch(1);
            try (var executor = Executors.newFixedThreadPool(candidates.size())) {
                try {
                    var futures = new java.util.ArrayList<java.util.concurrent.Future<ArtifactMutation>>();
                    for (Resource candidate : candidates) {
                        MongoClient client = MongoClients.create(MONGO.getReplicaSetUrl());
                        clients.add(client);
                        var independent = new MongoConfigurationArtifactStore(client, client.getDatabase(database.getName()), new SourceConfigCipher(new byte[32]));
                        futures.add(executor.submit(() -> {
                            ready.countDown();
                            if (!start.await(10, TimeUnit.SECONDS)) throw new AssertionError("start not released");
                            return independent.create(candidate);
                        }));
                    }
                    assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
                    start.countDown();
                    var outcomes = new java.util.ArrayList<ArtifactMutation>();
                    for (var future : futures) outcomes.add(future.get(20, TimeUnit.SECONDS));
                    assertThat(outcomes).filteredOn(ArtifactMutation.CREATED::equals).hasSize(1);
                    assertThat(outcomes).filteredOn(ArtifactMutation.ALREADY_EXISTS::equals).hasSize(4);
                    assertThat(store.list()).hasSize(1);
                    assertThat(revision(database)).isEqualTo(1);
                } finally {
                    start.countDown();
                    clients.forEach(MongoClient::close);
                }
            }
        });
    }

    @Test
    void scopedDefinitionBrowseCannotSelectAnAmbiguousGlobalId() {
        withStore((store, database) -> {
            store.save(definition("view", "ambiguous"));
            SystemCollections.TRANSFORM_DEFINITIONS.on(database).insertOne(MongoArtifactStore.toDocument(definition("transform", "ambiguous")));
            assertThatThrownBy(() -> store.listStored("view")).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThatThrownBy(() -> store.get("ambiguous")).isInstanceOf(TapstateException.class);
            assertThatThrownBy(store::list).isInstanceOf(TapstateException.class);
        });
    }

    @Test
    void definitionBodiesCannotChangeTheirPhysicalKindIdOrDeclaredHash() {
        withStore((store, database) -> {
            Resource definition = definition("view", "damaged");
            store.save(definition);
            var views = SystemCollections.VIEW_DEFINITIONS.on(database);
            Document original = views.find().first();
            for (Document update : List.of(new Document("body", MongoArtifactStore.toDocument(definition("transform", "damaged")).get("body")),
                    new Document("body.id", "another"), new Document("contentHash", "incorrect"))) {
                views.replaceOne(new Document("_id", "damaged"), original);
                views.updateOne(new Document("_id", "damaged"), new Document("$set", update));
                assertThatThrownBy(() -> store.get("damaged")).isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
                assertThat(store.listStored("view")).singleElement().satisfies(row -> assertThat(row.readable()).isFalse());
            }
        });
    }

    @Test
    void normalDefinitionChangesAndKindReplacementPreserveOneIdentityAndVersion() {
        withStore((store, database) -> {
            Resource transform = definition("transform", "definition");
            Resource view = definition("view", "definition");
            Resource serve = definition("serve", "definition");
            assertThat(store.create(transform)).isEqualTo(ArtifactMutation.CREATED);
            assertThat(store.create(view)).isEqualTo(ArtifactMutation.ALREADY_EXISTS);
            assertThat(store.replace("definition", CanonicalHash.of(transform), view)).isEqualTo(ArtifactMutation.REPLACED);
            assertThat(SystemCollections.TRANSFORM_DEFINITIONS.on(database).countDocuments()).isZero();
            assertThat(store.replace("definition", CanonicalHash.of(view), serve)).isEqualTo(ArtifactMutation.REPLACED);
            assertThat(SystemCollections.VIEW_DEFINITIONS.on(database).countDocuments()).isZero();
            assertThat(store.delete("definition", CanonicalHash.of(serve))).isEqualTo(ArtifactMutation.DELETED);
            assertThat(store.list()).isEmpty();
            assertThat(revision(database)).isEqualTo(4);
        });
    }

    @Test
    void separateCollectionsRetainEncryptedSourcesAndCanonicalReads() {
        withConfigurationStore((store, database) -> {
            Resource source = source("input", "private-sentinel");
            Resource pipeline = pipeline("flow");
            store.saveAll(List.of(source, pipeline));

            assertThat(SystemCollections.SOURCES.on(database).countDocuments()).isEqualTo(1);
            assertThat(SystemCollections.PIPELINES.on(database).countDocuments()).isEqualTo(1);
            assertThat(SystemCollections.SOURCES.on(database).find().first().toJson())
                    .doesNotContain("private-sentinel");
            assertThat(store.get("input")).contains(source);
            assertThat(store.get("flow")).contains(pipeline);
            assertThat(store.list()).containsExactlyInAnyOrder(source, pipeline);
            assertThat(store.listStored("source")).hasSize(1).allSatisfy(row -> {
                assertThat(row.id()).isEqualTo("input");
                assertThat(row.contentHash()).isEqualTo(CanonicalHash.of(source));
            });
            assertThat(store.listStored("pipeline")).hasSize(1);
            assertThat(store.listStored("view")).isEmpty();
            assertThat(revision(database)).isEqualTo(1);
            assertThat(database.listCollectionNames().into(new java.util.ArrayList<>()))
                    .containsExactlyInAnyOrder("sources", "pipelines", "configuration_version", "operator_generations",
                            "cluster_identity", "schema_migrations", "cluster_keys");
        });
    }

    @Test
    void refusingASiblingRollsBackBothTablesAndTheRevision() {
        withConfigurationStore((store, database) -> {
            Resource original = pipeline("existing");
            store.save(original);
            var refused = store.writeAll(List.of(ArtifactWrite.createOnly(source("fresh", "secret")),
                    ArtifactWrite.createOnly(pipeline("existing"))));
            assertThat(refused.appliedSuccessfully()).isFalse();
            assertThat(refused.refusal()).isEqualTo(ArtifactMutation.ALREADY_EXISTS);
            assertThat(store.get("fresh")).isEmpty();
            assertThat(store.get("existing")).contains(original);
            assertThat(revision(database)).isEqualTo(1);
        });
    }

    @Test
    void uniqueIndexFaultAbortsSiblingWritesRatherThanBecomingAnIdRefusal() {
        withConfigurationStore((store, database) -> {
            store.save(pipeline("existing"));
            SystemCollections.PIPELINES.on(database).createIndex(new Document("kind", 1),
                    new IndexOptions().unique(true));
            assertThatThrownBy(() -> store.writeAll(List.of(
                    ArtifactWrite.createOnly(source("fresh", "secret")),
                    ArtifactWrite.createOnly(pipeline("another")))))
                    .isInstanceOfSatisfying(TapstateException.class,
                            coded -> assertThat(coded.code()).isEqualTo(IoError.STORE_UNAVAILABLE));
            assertThat(store.get("fresh")).isEmpty();
            assertThat(store.get("another")).isEmpty();
            assertThat(revision(database)).isEqualTo(1);
        });
    }

    @Test
    void aReadDependencyInTheOtherTableGuardsTheWholeTransaction() {
        withConfigurationStore((store, database) -> {
            Resource original = source("input", "first");
            store.save(original);
            Resource replacement = source("input", "changed");
            store.replace("input", CanonicalHash.of(original), replacement);

            var result = store.writeAll(List.of(ArtifactWrite.createOnly(pipeline("flow"))
                    .guardedBy(Map.of("input", CanonicalHash.of(original)))));
            assertThat(result.refusal()).isEqualTo(ArtifactMutation.VERSION_CONFLICT);
            assertThat(result.refusedId()).isEqualTo("input");
            assertThat(store.get("flow")).isEmpty();
            assertThat(revision(database)).isEqualTo(2);
        });
    }

    @Test
    void normalCreateReplaceDeleteAllContendOnConfigurationRevision() {
        withConfigurationStore((store, database) -> {
            Resource original = source("flow", "original");
            assertThat(store.create(original)).isEqualTo(ArtifactMutation.CREATED);
            assertThat(revision(database)).isEqualTo(1);
            assertThat(store.create(source("flow", "secret"))).isEqualTo(ArtifactMutation.ALREADY_EXISTS);
            assertThat(revision(database)).isEqualTo(1);
            Resource changed = source("flow", "new-kind");
            assertThat(store.replace("flow", CanonicalHash.of(original), changed))
                    .isEqualTo(ArtifactMutation.REPLACED);
            assertThat(SystemCollections.PIPELINES.on(database).countDocuments()).isZero();
            assertThat(SystemCollections.SOURCES.on(database).countDocuments()).isEqualTo(1);
            assertThat(revision(database)).isEqualTo(2);
            assertThat(store.delete("flow", CanonicalHash.of(original))).isEqualTo(ArtifactMutation.VERSION_CONFLICT);
            assertThat(revision(database)).isEqualTo(2);
            assertThat(store.delete("flow", CanonicalHash.of(changed))).isEqualTo(ArtifactMutation.DELETED);
            assertThat(revision(database)).isEqualTo(3);
            assertThat(store.delete("flow", CanonicalHash.of(changed))).isEqualTo(ArtifactMutation.NOT_FOUND);
            assertThat(revision(database)).isEqualTo(3);
        });
    }

    @Test
    void distinctClientsRacingDifferentKindsHaveOnlyOneGlobalIdentityWinner() {
        withConfigurationStore((store, database) -> {
            try (MongoClient otherClient = MongoClients.create(MONGO.getReplicaSetUrl());
                    var executor = Executors.newFixedThreadPool(2)) {
                var other = new MongoConfigurationArtifactStore(otherClient,
                        otherClient.getDatabase(database.getName()), new SourceConfigCipher(new byte[32]));
                for (int round = 0; round < 8; round++) {
                    String id = "race_" + round;
                    CountDownLatch ready = new CountDownLatch(2);
                    CountDownLatch start = new CountDownLatch(1);
                    var source = executor.submit(() -> {
                        ready.countDown();
                        if (!start.await(10, TimeUnit.SECONDS)) throw new AssertionError("start not released");
                        return store.create(source(id, "secret"));
                    });
                    var pipeline = executor.submit(() -> {
                        ready.countDown();
                        if (!start.await(10, TimeUnit.SECONDS)) throw new AssertionError("start not released");
                        return other.create(pipeline(id));
                    });
                    assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
                    start.countDown();
                    assertThat(List.of(source.get(20, TimeUnit.SECONDS), pipeline.get(20, TimeUnit.SECONDS)))
                            .containsExactlyInAnyOrder(ArtifactMutation.CREATED, ArtifactMutation.ALREADY_EXISTS);
                    assertThat(SystemCollections.SOURCES.on(database).countDocuments(new Document("_id", id))
                            + SystemCollections.PIPELINES.on(database).countDocuments(new Document("_id", id)))
                            .isEqualTo(1);
                }
                assertThat(revision(database)).isEqualTo(8);
            }
        });
    }

    @Test
    void ambiguousStoredIdentityIsCorruptionAndNeverSelectsOneTable() {
        withConfigurationStore((store, database) -> {
            store.save(source("shared", "secret"));
            SystemCollections.PIPELINES.on(database).insertOne(MongoArtifactStore.toDocument(pipeline("shared")));
            assertThatThrownBy(() -> store.get("shared"))
                    .isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(error.args()).containsEntry("field", "identity");
                    });
            assertThatThrownBy(store::listStored).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> store.delete("shared", CanonicalHash.of(pipeline("shared"))))
                    .isInstanceOf(TapstateException.class);
            assertThat(revision(database)).isEqualTo(1);
        });
    }

    @Test
    void anUninitializedOrInvalidVersionRefusesWritesWithoutRepairingIt() {
        withStore((store, database) -> {
            var versions = SystemCollections.CONFIGURATION_VERSION.on(database);
            for (Object value : new Object[]{null, "0", -1L, Long.MAX_VALUE}) {
                versions.deleteMany(new Document());
                if (value != null) versions.insertOne(new Document("_id", ConfigurationVersion.ID)
                        .append("revision", value));
                assertThatThrownBy(() -> store.create(pipeline("forbidden")))
                        .isInstanceOfSatisfying(TapstateException.class,
                                error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
                assertThat(SystemCollections.PIPELINES.on(database).countDocuments()).isZero();
                assertThat(versions.countDocuments()).isEqualTo(value == null ? 0 : 1);
            }
        });
    }

    @Test
    void emptyWritesDoNotCreateOrTouchControlFacts() {
        withStore((store, database) -> {
            SystemCollections.CONFIGURATION_VERSION.on(database).deleteMany(new Document());
            assertThat(store.writeAll(List.of()).appliedSuccessfully()).isTrue();
            store.saveAll(List.of());
            assertThat(store.saveAll(List.of(), Map.of("absent", "hash"))).isEmpty();
            assertThat(SystemCollections.CONFIGURATION_VERSION.on(database).countDocuments()).isZero();
        });
    }

    @Test
    void theConfigurationDomainReopensWithTheSameKeyAndNoCacheResources() {
        withStore((unused, database) -> {
            installConfigFacts(database);
            String uri = configurationUri(database);
            Document key = SystemCollections.CLUSTER_KEYS.on(database).find().first();
            Resource original = source("input", "durable-secret");
            try (var domain = MongoConfigurationDomain.open(settings(uri), "cluster-a")) {
                domain.artifacts().save(original);
            }
            try (var replacement = MongoConfigurationDomain.open(settings(uri), "cluster-a")) {
                assertThat(replacement.artifacts().get("input")).contains(original);
                assertThat(replacement.artifacts().create(source("next", "next-secret")))
                        .isEqualTo(ArtifactMutation.CREATED);
            }
            Document reopened = SystemCollections.CLUSTER_KEYS.on(database).find().first();
            assertThat(reopened.get("keyId")).isEqualTo(key.get("keyId"));
            assertThat(reopened.get("material")).isEqualTo(key.get("material"));
            assertThat(reopened.getLong("sourceWriteFence")).isEqualTo(2);
            assertThat(SystemCollections.CLUSTER_KEYS.on(database).countDocuments()).isEqualTo(1);
            assertThat(database.listCollectionNames().into(new java.util.ArrayList<>()))
                    .containsExactlyInAnyOrder("configuration_version", "cluster_identity", "schema_migrations",
                            "cluster_keys", "storage_setup", "sources", "pipeline_drafts", "nest_dead_letters");
        });
    }

    @ParameterizedTest @EnumSource(RestoredKey.class)
    void aNativeConfigurationSnapshotRequiresItsPairedKeyAfterRestore(RestoredKey restoredKey) {
        String suffix = UUID.randomUUID().toString().replace("-", "");
        try (var client = MongoClients.create(MONGO.getReplicaSetUrl())) {
            var original = client.getDatabase("native_backup_" + suffix);
            var restored = client.getDatabase("native_restore_" + suffix);
            Resource expected = source("restored_source", "paired-source-secret");
            var setup = new io.tapstate.spi.store.StorageSetupScope("cluster-a", "installation-a", "setup-a", 1);
            try {
                io.tapstate.spi.store.StorageBinding binding;
                try (var domain = MongoConfigurationBootstrap.prepare(settings(configurationUri(original)),
                        setup.clusterId(), setup.installationId(), setup.operationId(), setup.generation())) {
                    binding = domain.bindings().commit(setup, io.tapstate.spi.store.StorageBinding.Mode.OP,
                            new io.tapstate.spi.store.StorageBinding.Connection(io.tapstate.spi.store.StorageBinding.Connection.Kind.MONGODB,
                                    "mongodb://paired-user:paired-cache-secret@cache.invalid/cache?tls=true", "cache", null),
                            (io.tapstate.core.model.SourceResource) source("views", "paired-target-secret"));
                    domain.artifacts().save(expected);
                }
                Document key = SystemCollections.CLUSTER_KEYS.on(original).find().first();
                Document encryptedSource = SystemCollections.SOURCES.on(original).find(new Document("_id", expected.id())).first();
                Document encryptedBinding = SystemCollections.STORAGE_BINDING.on(original).find().first();
                assertThat(encryptedSource.toJson()).doesNotContain("paired-source-secret");
                assertThat(encryptedBinding.toJson()).doesNotContain("paired-cache-secret");
                restoreNativeConfiguration(original, restored);
                if (restoredKey == RestoredKey.MISSING) SystemCollections.CLUSTER_KEYS.on(restored).deleteMany(new Document());
                if (restoredKey == RestoredKey.WRONG) {
                    byte[] wrong = new byte[32]; java.util.Arrays.fill(wrong, (byte) 7);
                    assertThat(SourceConfigCipher.fingerprint(wrong)).isNotEqualTo(key.getString("keyId"));
                    SystemCollections.CLUSTER_KEYS.on(restored).updateOne(new Document("_id", "cluster"),
                            new Document("$set", new Document("keyId", SourceConfigCipher.fingerprint(wrong))
                                    .append("material", Base64.getUrlEncoder().withoutPadding().encodeToString(wrong))));
                }
                Document retainedKey = SystemCollections.CLUSTER_KEYS.on(restored).find().first();
                if (restoredKey == RestoredKey.PAIRED) {
                    for (int boot = 0; boot < 2; boot++) {
                        try (var domain = MongoConfigurationDomain.openExisting(settings(configurationUri(restored)))) {
                            assertThat(domain.artifacts().get(expected.id())).contains(expected);
                            assertThat(domain.bindings().load()).contains(binding);
                        }
                        assertThat(SystemCollections.CLUSTER_KEYS.on(restored).find().first()).isEqualTo(key);
                    }
                } else {
                    assertThatThrownBy(() -> {
                        try (var unexpected = MongoConfigurationDomain.openExisting(settings(configurationUri(restored)))) {
                            assertThat(unexpected.clusterId()).isEqualTo(setup.clusterId());
                        }
                    })
                            .isInstanceOfSatisfying(TapstateException.class, failure -> {
                                assertThat(failure.code()).isEqualTo(restoredKey == RestoredKey.MISSING
                                        ? StoreError.SOURCE_CONFIG_KEYRING_INVALID : IoError.DOCUMENT_UNREADABLE);
                                assertThat(failure.toString()).doesNotContain("paired-source-secret", "paired-cache-secret", "paired-target-secret");
                            });
                }
                assertThat(SystemCollections.CLUSTER_KEYS.on(restored).find().first()).isEqualTo(retainedKey);
                assertThat(SystemCollections.SOURCES.on(restored).find(new Document("_id", expected.id())).first()).isEqualTo(encryptedSource);
                assertThat(SystemCollections.STORAGE_BINDING.on(restored).find().first()).isEqualTo(encryptedBinding);
            } finally { restored.drop(); original.drop(); }
        }
    }

    private enum RestoredKey { PAIRED, MISSING, WRONG }

    /** Test-owned BSON and index restore; this is no general backup service or runtime recovery entry. */
    private static void restoreNativeConfiguration(MongoDatabase original, MongoDatabase restored) {
        for (String name : original.listCollectionNames()) {
            restored.createCollection(name);
            var from = original.getCollection(name);
            var rows = from.find().into(new java.util.ArrayList<>());
            if (!rows.isEmpty()) restored.getCollection(name).insertMany(rows.stream().map(Document::new).toList());
            var indexes = from.listIndexes().into(new java.util.ArrayList<>()).stream()
                    .filter(index -> !"_id_".equals(index.getString("name")))
                    .map(index -> { var copy = new Document(index); copy.remove("v"); copy.remove("ns"); return copy; }).toList();
            if (!indexes.isEmpty()) restored.runCommand(new Document("createIndexes", name).append("indexes", indexes));
        }
    }

    @Test
    void missingKeysAreNeverRegeneratedByOpenOrAnExistingWriter() {
        withStore((unused, database) -> {
            installConfigFacts(database);
            String uri = configurationUri(database);
            try (var domain = MongoConfigurationDomain.open(settings(uri), "cluster-a")) {
                domain.artifacts().save(source("original", "secret"));
                SystemCollections.CLUSTER_KEYS.on(database).deleteMany(new Document());
                assertThatThrownBy(() -> domain.artifacts().save(source("forbidden", "secret")))
                        .isInstanceOfSatisfying(TapstateException.class,
                                error -> assertThat(error.code()).isEqualTo(StoreError.SOURCE_CONFIG_KEYRING_INVALID));
                assertThat(revision(database)).isEqualTo(1);
            }
            assertThatThrownBy(() -> MongoConfigurationDomain.open(settings(uri), "cluster-a"))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(StoreError.SOURCE_CONFIG_KEYRING_INVALID));
            assertThat(SystemCollections.CLUSTER_KEYS.on(database).countDocuments()).isZero();
            assertThat(SystemCollections.SOURCES.on(database).countDocuments()).isEqualTo(1);
        });
    }

    @Test
    void aDifferentValidKeyDoesNotBecomeAnImplicitRotation() {
        withStore((unused, database) -> {
            installConfigFacts(database);
            try (var domain = MongoConfigurationDomain.open(settings(configurationUri(database)), "cluster-a")) {
                byte[] replacement = new byte[32];
                java.util.Arrays.fill(replacement, (byte) 7);
                SystemCollections.CLUSTER_KEYS.on(database).updateOne(new Document("_id", "cluster"),
                        new Document("$set", new Document("keyId", SourceConfigCipher.fingerprint(replacement))
                                .append("material", Base64.getUrlEncoder().withoutPadding().encodeToString(replacement))));
                assertThatThrownBy(() -> domain.artifacts().create(source("forbidden", "secret")))
                        .isInstanceOfSatisfying(TapstateException.class,
                                error -> assertThat(error.code()).isEqualTo(StoreError.SOURCE_CONFIG_KEYRING_INVALID));
                assertThat(revision(database)).isZero();
                assertThat(SystemCollections.SOURCES.on(database).countDocuments()).isZero();
            }
        });
    }

    @Test
    void legacyUnknownAndNewerLayoutsAreRefusedWithoutRunningOldMigrations() {
        withStore((unused, database) -> {
            installConfigFacts(database);
            String uri = configurationUri(database);
            var identity = SystemCollections.CONFIG_CLUSTER_IDENTITY.on(database);
            identity.updateOne(new Document("_id", "cluster"), new Document("$unset", new Document("layoutId", "")));
            assertThatThrownBy(() -> MongoConfigurationDomain.open(settings(uri), "cluster-a"))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThat(identity.find().first()).doesNotContainKey("layoutId");
            identity.updateOne(new Document("_id", "cluster"),
                    new Document("$set", new Document("layoutId", MongoConfigurationDomain.LAYOUT)));
            assertThatThrownBy(() -> MongoConfigurationDomain.open(settings(uri), "wrong-cluster"))
                    .isInstanceOf(TapstateException.class);
            SystemCollections.SCHEMA_MIGRATIONS.on(database).updateOne(new Document("_id", "config"),
                    new Document("$set", new Document("installedVersion", MongoConfigurationDomain.SCHEMA_VERSION + 1)));
            assertThatThrownBy(() -> MongoConfigurationDomain.open(settings(uri), "cluster-a"))
                    .isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(MigrationError.DATA_NEWER_THAN_BINARY);
                        int supported = MongoConfigurationDomain.SCHEMA_VERSION;
                        assertThat(error.args()).isEqualTo(Map.of("installed", String.valueOf(supported + 1),
                                "supported", String.valueOf(supported)));
                    });
            assertThat(database.listCollectionNames().into(new java.util.ArrayList<>()))
                    .doesNotContain("system_meta", "workload_claims", "operator_state", "srs_meta");
        });
    }

    @Test
    void malformedKeyAndEncryptedSourceFailBeforeTheDomainIsExposed() {
        withStore((store, database) -> {
            installConfigFacts(database);
            String uri = configurationUri(database);
            var keys = SystemCollections.CLUSTER_KEYS.on(database);
            keys.updateOne(new Document("_id", "cluster"),
                    new Document("$set", new Document("material", "not-base64!")));
            assertThatThrownBy(() -> MongoConfigurationDomain.open(settings(uri), "cluster-a"))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(StoreError.SOURCE_CONFIG_KEYRING_INVALID));
            keys.updateOne(new Document("_id", "cluster"), new Document("$set", new Document("material",
                    Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[32]))));
            store.save(source("damaged", "secret"));
            SystemCollections.SOURCES.on(database).updateOne(new Document("_id", "damaged"),
                    new Document("$set", new Document("body.config", "bad-envelope")));
            assertThatThrownBy(() -> MongoConfigurationDomain.open(settings(uri), "cluster-a"))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThat(keys.countDocuments()).isEqualTo(1);
        });
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"ordinary-open", "offline-operation", "absent-marker", "different-setup-cluster"})
    void startupDoesNotInventConversationPreparationAuthority(String mode) {
        withStore((unused, database) -> {
            SystemCollections.CONFIGURATION_VERSION.on(database).drop();
            SystemCollections.SCHEMA_MIGRATIONS.on(database).drop();
            var settings = settings(configurationUri(database));
            try (var original = MongoConfigurationBootstrap.prepare(settings, "cluster-a", "installation-a", "setup-a", 1)) {
                assertThat(original.drafts().conversations()).isPresent();
            }
            var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(database);
            var schema = schemas.find(new Document("_id", "config")).first();
            var marker = schema.get(MongoAiConversationSchema.FIELD, Document.class);
            marker.put("phase", "PREPARING"); marker.put("cursor", 0);
            if (mode.equals("offline-operation")) marker.put("operationId", "offline-upgrade");
            if (mode.equals("absent-marker")) {
                schema.put("installedVersion", schema.remove(MongoAiConversationSchema.BASE));
                schema.remove(MongoAiConversationSchema.FIELD);
            }
            schemas.replaceOne(new Document("_id", "config"), schema);
            if (mode.equals("different-setup-cluster")) SystemCollections.STORAGE_SETUP.on(database)
                    .updateOne(new Document("_id", "cluster"), new Document("$set", new Document("clusterId", "other-cluster")));
            var originalSchema = schemas.find(new Document("_id", "config")).first();
            if (mode.equals("different-setup-cluster")) {
                assertThatThrownBy(() -> MongoConfigurationDomain.openForBusinessStartup(settings, "cluster-a"))
                        .isInstanceOfSatisfying(TapstateException.class,
                                error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            } else {
                try (var reopened = mode.equals("ordinary-open") ? MongoConfigurationDomain.open(settings, "cluster-a")
                        : MongoConfigurationDomain.openForBusinessStartup(settings, "cluster-a")) {
                    assertThat(reopened.drafts().conversations()).isEmpty();
                }
            }
            assertThat(schemas.find(new Document("_id", "config")).first()).isEqualTo(originalSchema);
        });
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,none", "true,none", "false,operation", "false,cursor", "false,extra", "false,schema"})
    void sameConversationPreparationAcceptsAPeerFinishingAfterItsCursorRead(boolean collectionMissing, String damage) {
        withStore((unused, database) -> {
            SystemCollections.CONFIGURATION_VERSION.on(database).drop();
            SystemCollections.SCHEMA_MIGRATIONS.on(database).drop();
            var settings = settings(configurationUri(database));
            try (var bootstrapped = MongoConfigurationBootstrap.prepare(settings, "cluster-a", "installation-a", "setup-a", 1);
                    var peer = MongoConnection.forConfiguration(settings)) {
                peer.verifyConnectivity();
                var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(database);
                var marker = schemas.find(new Document("_id", "config")).first()
                        .get(MongoAiConversationSchema.FIELD, Document.class);
                marker.put("phase", "PREPARING"); marker.put("cursor", 0);
                schemas.updateOne(new Document("_id", "config"),
                        new Document("$set", new Document(MongoAiConversationSchema.FIELD, marker)));
                if (collectionMissing) MongoAiConversationSchema.TABLES.getFirst().on(database).drop();
                var observedDatabase = org.mockito.Mockito.spy(peer.database());
                var observedConnection = org.mockito.Mockito.mock(MongoConnection.class);
                org.mockito.Mockito.when(observedConnection.database()).thenReturn(observedDatabase);
                org.mockito.Mockito.when(observedConnection.client()).thenReturn(peer.client());
                var peerRan = new java.util.concurrent.atomic.AtomicBoolean();
                org.mockito.Mockito.doAnswer(call -> {
                    var names = database.listCollectionNames().into(new java.util.HashSet<String>());
                    if (peerRan.compareAndSet(false, true)) {
                        MongoAiConversationSchema.prepare(peer, "cluster-a", "setup-a");
                        if (!damage.equals("none")) {
                            String field = switch (damage) {
                                case "operation" -> MongoAiConversationSchema.FIELD + ".operationId";
                                case "cursor" -> MongoAiConversationSchema.FIELD + ".cursor";
                                case "extra" -> MongoAiConversationSchema.FIELD + ".unexpected";
                                default -> "unexpected";
                            };
                            Object value = damage.equals("cursor") ? 0 : "changed";
                            schemas.updateOne(new Document("_id", "config"), new Document("$set", new Document(field, value)));
                        }
                    }
                    var snapshot = org.mockito.Mockito.mock(com.mongodb.client.ListCollectionNamesIterable.class);
                    org.mockito.Mockito.when(snapshot.into(org.mockito.ArgumentMatchers.any())).thenAnswer(into -> {
                        @SuppressWarnings("unchecked") var destination = (java.util.Collection<String>) into.getArgument(0);
                        destination.addAll(names); return destination;
                    });
                    return snapshot;
                }).when(observedDatabase).listCollectionNames();

                if (!damage.equals("none")) {
                    assertThatThrownBy(() -> MongoAiConversationSchema.prepare(observedConnection, "cluster-a", "setup-a"))
                            .isInstanceOfSatisfying(TapstateException.class,
                                    error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
                    assertThat(peerRan).isTrue();
                    return;
                }
                MongoAiConversationSchema.prepare(observedConnection, "cluster-a", "setup-a");

                assertThat(peerRan).isTrue();
                assertThat(schemas.find(new Document("_id", "config")).first()
                        .get(MongoAiConversationSchema.FIELD, Document.class))
                        .containsEntry("phase", "READY").containsEntry("cursor", MongoAiConversationSchema.TABLES.size())
                        .containsEntry("operationId", "setup-a");
                try (var reopened = MongoConfigurationDomain.open(settings, "cluster-a")) {
                    assertThat(reopened.drafts().conversations()).isPresent();
                }
            }
        });
    }

    @Test
    void concurrentBootstrapProcessesChooseOnePersistentKeyAndOneOperation() {
        withStore((unused, database) -> {
            SystemCollections.CONFIGURATION_VERSION.on(database).drop();
            SystemCollections.SCHEMA_MIGRATIONS.on(database).drop();
            try (var executor = Executors.newFixedThreadPool(2)) {
                CountDownLatch start = new CountDownLatch(1);
                var first = executor.submit(() -> {
                    if (!start.await(10, TimeUnit.SECONDS)) throw new AssertionError("start not released");
                    return MongoConfigurationBootstrap.prepare(settings(configurationUri(database)),
                            "cluster-a", "installation-a", "setup-a", 1);
                });
                var second = executor.submit(() -> {
                    if (!start.await(10, TimeUnit.SECONDS)) throw new AssertionError("start not released");
                    return MongoConfigurationBootstrap.prepare(settings(configurationUri(database)),
                            "cluster-a", "installation-a", "setup-a", 1);
                });
                start.countDown();
                try (var firstDomain = first.get(30, TimeUnit.SECONDS);
                        var secondDomain = second.get(30, TimeUnit.SECONDS)) {
                    Resource source = source("proof", "only-winning-key");
                    firstDomain.artifacts().save(source);
                    assertThat(secondDomain.artifacts().get("proof")).contains(source);
                }
            }
            Document key = SystemCollections.CLUSTER_KEYS.on(database).find().first();
            try (var retry = MongoConfigurationBootstrap.prepare(settings(configurationUri(database)),
                    "cluster-a", "installation-a", "setup-a", 1)) {
                assertThat(retry.artifacts().get("proof")).isPresent();
                assertThat(SystemCollections.CLUSTER_KEYS.on(database).find().first()).isEqualTo(key);
                assertThat(retry.alertSchemaVersion()).isEqualTo(MongoAlertStorageSchema.VERSION);
            }
            assertThat(SystemCollections.CLUSTER_KEYS.on(database).countDocuments()).isEqualTo(1);
            assertThat(SystemCollections.STORAGE_SETUP.on(database).find().first())
                    .containsEntry("phase", MongoConfigurationBootstrap.PREPARED)
                    .containsEntry("operationId", "setup-a").containsEntry("generation", 1L);
            assertThat(database.listCollectionNames().into(new java.util.ArrayList<>()))
                    .containsExactlyInAnyOrder("storage_setup", "cluster_identity", "cluster_keys",
                            "schema_migrations", "configuration_version", "sources", "pdk_note_origins", "pdk_note_carries", "pipeline_drafts", "configuration_imports", "nest_dead_letters", "capture_preparations",
                            "alert_rules", "alert_receivers", "alert_subscriptions", "alert_silences", "alert_instances",
                            "alert_episodes", "alert_transitions", "alert_notification_schedules", "alert_delivery_intents",
                            "alert_target_limits", "alert_test_quotas", "alert_node_lifecycles", "ai_provider_settings",
                            "retry_settings", "pipeline_key_move_windows", "srs_replica_settings",
                            "ai_pipeline_bindings", "ai_conversations", "ai_turns", "ai_attempts", "ai_parts", "ai_actions", "ai_usage_limits");
            assertThat(SystemCollections.PIPELINE_KEY_MOVE_WINDOWS.on(database).countDocuments()).isZero();
            assertThat(SystemCollections.CAPTURE_PREPARATIONS.on(database).countDocuments()).isZero();
            assertThat(SystemCollections.PDK_NOTE_ORIGINS.on(database).countDocuments()).isZero();
            assertThat(SystemCollections.PDK_NOTE_CARRIES.on(database).countDocuments()).isZero();
            for (var table : List.of(SystemCollections.PDK_NOTE_ORIGINS, SystemCollections.PDK_NOTE_CARRIES)) {
                for (var index : table.indexes()) assertThat(IndexEnsure.existing(table.on(database), index)).isNotNull();
            }
        });
    }

    @Test
    void bootstrapCannotResetAnotherOperationOrACompletedPhase() {
        withStore((unused, database) -> {
            SystemCollections.CONFIGURATION_VERSION.on(database).drop();
            SystemCollections.SCHEMA_MIGRATIONS.on(database).drop();
            try (var domain = MongoConfigurationBootstrap.prepare(settings(configurationUri(database)),
                    "cluster-a", "installation-a", "setup-a", 1)) {
                domain.artifacts().save(source("original", "secret"));
            }
            Document key = SystemCollections.CLUSTER_KEYS.on(database).find().first();
            for (String[] identity : List.of(new String[]{"cluster-b", "installation-a", "setup-a"},
                    new String[]{"cluster-a", "installation-b", "setup-a"},
                    new String[]{"cluster-a", "installation-a", "setup-b"})) {
                assertThatThrownBy(() -> MongoConfigurationBootstrap.prepare(settings(configurationUri(database)),
                        identity[0], identity[1], identity[2], 1))
                        .isInstanceOfSatisfying(TapstateException.class,
                                error -> assertThat(error.code()).isEqualTo(StoreError.INITIALIZATION_REFUSED));
            }
            assertThatThrownBy(() -> MongoConfigurationBootstrap.prepare(settings(configurationUri(database)),
                    "cluster-a", "installation-a", "setup-a", 2)).isInstanceOf(TapstateException.class);
            SystemCollections.STORAGE_SETUP.on(database).updateOne(new Document("_id", "cluster"),
                    new Document("$set", new Document("phase", "COMPLETE")));
            assertThatThrownBy(() -> MongoConfigurationBootstrap.prepare(settings(configurationUri(database)),
                    "cluster-a", "installation-a", "setup-a", 1)).isInstanceOf(TapstateException.class);
            assertThat(SystemCollections.CLUSTER_KEYS.on(database).find().first()).isEqualTo(key);
            assertThat(revision(database)).isEqualTo(1);
        });
    }

    @Test
    void bootstrapDoesNotBrandAnOccupiedTargetOrRepairAMissingKey() {
        withStore((unused, database) -> {
            // Even one pre-existing control fact without the complete identity is an unknown target.
            assertThatThrownBy(() -> MongoConfigurationBootstrap.prepare(settings(configurationUri(database)),
                    "cluster-a", "installation-a", "setup-a", 1))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(StoreError.INITIALIZATION_REFUSED));
            assertThat(SystemCollections.CLUSTER_KEYS.on(database).countDocuments()).isZero();
            assertThat(SystemCollections.CONFIG_CLUSTER_IDENTITY.on(database).countDocuments()).isZero();
            SystemCollections.CONFIGURATION_VERSION.on(database).drop();
            SystemCollections.SCHEMA_MIGRATIONS.on(database).drop();
            try (var ignored = MongoConfigurationBootstrap.prepare(settings(configurationUri(database)),
                    "cluster-a", "installation-a", "setup-a", 1)) {
                assertThat(SystemCollections.CLUSTER_KEYS.on(database).countDocuments()).isEqualTo(1);
            }
            SystemCollections.CLUSTER_KEYS.on(database).deleteMany(new Document());
            assertThatThrownBy(() -> MongoConfigurationBootstrap.prepare(settings(configurationUri(database)),
                    "cluster-a", "installation-a", "setup-a", 1))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(StoreError.SOURCE_CONFIG_KEYRING_INVALID));
            assertThat(SystemCollections.CLUSTER_KEYS.on(database).countDocuments()).isZero();
        });
    }

    @Test
    void bootstrapNamespaceFailuresAreCodedAndDoNotWriteAnyFacts() {
        withStore((unused, database) -> {
            SystemCollections.CONFIGURATION_VERSION.on(database).drop();
            SystemCollections.SCHEMA_MIGRATIONS.on(database).drop();
            try (MongoClient admin = MongoClients.create(MONGO.getReplicaSetUrl())) {
                admin.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                        .append("mode", new Document("times", 1))
                        .append("data", new Document("failCommands", List.of("listCollections"))
                                .append("errorCode", 13)));
                try {
                    assertThatThrownBy(() -> MongoConfigurationBootstrap.prepare(settings(configurationUri(database)),
                            "cluster-a", "installation-a", "setup-a", 1))
                            .isInstanceOfSatisfying(TapstateException.class, coded -> {
                                assertThat(coded.code()).isEqualTo(IoError.STORE_UNAVAILABLE);
                                assertThat(coded.args()).containsExactlyEntriesOf(
                                        Map.of("detail", "MongoCommandException code=13"));
                                assertThat(coded.getCause()).isNull();
                            });
                } finally {
                    admin.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                            .append("mode", "off"));
                }
            }
            assertThat(database.listCollectionNames().into(new java.util.ArrayList<>())).isEmpty();
        });
    }

    @Test
    void layoutMutationsParticipateInTheSameConfigurationRevision() {
        withStore((unused, database) -> {
            installConfigFacts(database);
            try (var domain = MongoConfigurationDomain.open(settings(configurationUri(database)), "cluster-a")) {
                domain.artifacts().create(pipeline("flow"));
                PipelineLayout layout = new PipelineLayout("flow",
                        Map.of("step", new PipelineLayout.NodePosition(10, 20)),
                        new PipelineLayout.Viewport(1, 2, 1));
                domain.layouts().save(layout);
                assertThat(domain.layouts().get("flow")).contains(layout);
                assertThat(revision(database)).isEqualTo(2);
                domain.layouts().delete("flow");
                assertThat(domain.layouts().get("flow")).isEmpty();
                assertThat(revision(database)).isEqualTo(3);
            }
        });
    }

    @Test
    void aFailedLayoutWriteRollsBackTheConfigurationRevision() {
        withStore((unused, database) -> {
            installConfigFacts(database);
            try (var domain = MongoConfigurationDomain.open(settings(configurationUri(database)), "cluster-a")) {
                domain.artifacts().saveAll(List.of(pipeline("one"), pipeline("two")));
                PipelineLayout first = new PipelineLayout("one", Map.of(), new PipelineLayout.Viewport(0, 0, 1));
                domain.layouts().save(first);
                SystemCollections.CONFIG_PIPELINE_LAYOUTS.on(database).createIndex(new Document("viewport.zoom", 1),
                        new IndexOptions().unique(true));
                assertThatThrownBy(() -> domain.layouts().save(new PipelineLayout("two", Map.of(),
                        new PipelineLayout.Viewport(1, 1, 1))))
                        .isInstanceOfSatisfying(TapstateException.class,
                                error -> assertThat(error.code()).isEqualTo(IoError.STORE_UNAVAILABLE));
                assertThat(revision(database)).isEqualTo(2);
                assertThat(domain.layouts().get("one")).contains(first);
                assertThat(domain.layouts().get("two")).isEmpty();
            }
        });
    }

    @Test
    void configurationCommitReservesAllPrivateConnectorScopesWithThePipeline() {
        withBound((domain, database) -> {
            Resource pipeline = PARSER.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: shared
                    view:
                      id: shared
                      from: shared.orders
                      primary_key: id
                    serve:
                      from: shared
                      sync:
                        - id: sink
                          source: shared
                    """);
            domain.artifacts().saveAll(List.of(source("shared", "secret"), pipeline));
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(database).countDocuments(new Document("ownerId", "flow")))
                    .as("all private scopes must commit with the authoring resource").isEqualTo(3);
            for (var purpose : io.tapstate.core.model.PipelineNode.Purpose.values()) {
                var node = new io.tapstate.core.model.PipelineNode("flow",
                        purpose == io.tapstate.core.model.PipelineNode.Purpose.SYNC ? "sink" : "shared");
                var owner = io.tapstate.spi.store.RequiredNoteOwner.forNode(1, node, purpose, 1);
                assertThat(domain.requiredNotes().open(owner).generation()).isOne();
            }
        });
    }

    @Test
    void updatingAReferencedServeDefinitionReservesNewSinksFromTheCommittedCandidate() {
        withBound((domain, database) -> {
            Resource pipeline = PARSER.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: src
                    serve:
                      use: reusable
                      from: src.orders
                    """);
            Resource original = PARSER.parse("version: tapstate/v1\nkind: serve\nid: reusable\nsync: [{id: sink_a, source: target}]\n");
            domain.artifacts().saveAll(List.of(pipeline, original, source("src", "secret"), source("target", "secret")));
            Resource replacement = PARSER.parse("version: tapstate/v1\nkind: serve\nid: reusable\nsync: [{id: sink_a, source: target}, {id: sink_b, source: target}]\n");
            domain.artifacts().replace(original.id(), CanonicalHash.of(original), replacement);
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(database).countDocuments(new Document("ownerId", "flow")))
                    .as("definition-only mutation includes stored Pipeline referrers").isEqualTo(3);
            for (String id : List.of("sink_a", "sink_b")) {
                var owner = io.tapstate.spi.store.RequiredNoteOwner.forNode(1,
                        new io.tapstate.core.model.PipelineNode("flow", id),
                        io.tapstate.core.model.PipelineNode.Purpose.SYNC, 1);
                assertThat(domain.requiredNotes().open(owner).generation()).isOne();
            }
            assertThat(domain.artifacts().get("flow")).contains(pipeline);
            assertThat(revision(database)).isEqualTo(3);
        });
    }

    @Test
    void aKnownScopeKeepsItsGenerationAndMissingFactsAreNeverRecreatedByAuthoring() {
        withBound((domain, database) -> {
            Resource pipeline = capturePipeline("flow");
            domain.artifacts().saveAll(List.of(source("src", "secret"), pipeline));
            var owner = io.tapstate.spi.store.RequiredNoteOwner.forNode(1,
                    new io.tapstate.core.model.PipelineNode("flow", "src"),
                    io.tapstate.core.model.PipelineNode.Purpose.CAPTURE, 1);
            var original = domain.requiredNotes().open(owner);
            var origin = new io.tapstate.spi.store.RequiredNoteOrigin("mongodb", "a".repeat(64), new byte[]{1});
            domain.requiredNotes().prepareOrigin(original, origin);
            var cleared = domain.requiredNotes().clear(original, false);
            assertThat(domain.artifacts().replace("flow", CanonicalHash.of(pipeline), pipeline)).isEqualTo(ArtifactMutation.REPLACED);
            assertThat(domain.requiredNotes().open(owner)).isEqualTo(cleared);
            assertThat(domain.requiredNotes().origin(cleared)).isEqualTo(origin);
            long before = revision(database);
            SystemCollections.PDK_NOTE_SCOPES.on(database).deleteOne(new Document("ownerId", "flow"));
            assertThatThrownBy(() -> domain.artifacts().replace("flow", CanonicalHash.of(pipeline), pipeline))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(IoError.NOTE_SCOPE_UNAVAILABLE));
            assertThat(revision(database)).isEqualTo(before);
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(database).countDocuments(new Document("ownerId", "flow"))).isZero();
        });
    }

    @Test
    void scopeInsertionFailureRollsBackResourcesMappingsAndTheConfigurationRevision() {
        withBound((domain, database) -> {
            SystemCollections.PDK_NOTE_SCOPES.on(database).createIndex(new Document("ownerId", 1),
                    new IndexOptions().unique(true));
            Resource pipeline = PARSER.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: shared
                    view:
                      id: shared
                      from: shared.orders
                      primary_key: id
                    """);
            long before = revision(database);
            assertThatThrownBy(() -> domain.artifacts().saveAll(List.of(source("shared", "secret"), pipeline)))
                    .isInstanceOf(TapstateException.class);
            assertThat(domain.artifacts().get("shared")).isEmpty();
            assertThat(domain.artifacts().get("flow")).isEmpty();
            assertThat(domain.pipelineStates().read("flow")).isEmpty();
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(database).countDocuments(new Document("ownerId", "flow"))).isZero();
            assertThat(revision(database)).isEqualTo(before);
        });
    }

    @Test
    void concurrentDefinitionUpdateAndPipelineCreationCannotMissEitherCommittedScopeSet() {
        withBound((domain, database) -> {
            Resource original = PARSER.parse("version: tapstate/v1\nkind: serve\nid: reusable\nsync: [{id: sink_a, source: target}]\n");
            Resource replacement = PARSER.parse("version: tapstate/v1\nkind: serve\nid: reusable\nsync: [{id: sink_a, source: target}, {id: sink_b, source: target}]\n");
            Resource first = servedPipeline("first");
            Resource second = servedPipeline("second");
            domain.artifacts().saveAll(List.of(source("src", "secret"), source("target", "secret"), original, first));
            try (var other = MongoConfigurationDomain.open(settings(configurationUri(database)), "cluster-a");
                    var executor = Executors.newFixedThreadPool(2)) {
                CountDownLatch ready = new CountDownLatch(2);
                CountDownLatch start = new CountDownLatch(1);
                var changed = executor.submit(() -> {
                    ready.countDown();
                    if (!start.await(10, TimeUnit.SECONDS)) throw new AssertionError("start not released");
                    return domain.artifacts().replace("reusable", CanonicalHash.of(original), replacement);
                });
                var created = executor.submit(() -> {
                    ready.countDown();
                    if (!start.await(10, TimeUnit.SECONDS)) throw new AssertionError("start not released");
                    return other.artifacts().create(second);
                });
                assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
                start.countDown();
                assertThat(changed.get(20, TimeUnit.SECONDS)).isEqualTo(ArtifactMutation.REPLACED);
                assertThat(created.get(20, TimeUnit.SECONDS)).isEqualTo(ArtifactMutation.CREATED);
            } catch (Exception failure) { throw new AssertionError(failure); }
            for (String pipelineId : List.of("first", "second")) {
                assertThat(SystemCollections.PDK_NOTE_SCOPES.on(database).countDocuments(new Document("ownerId", pipelineId)))
                        .isEqualTo(3);
                for (String sink : List.of("sink_a", "sink_b")) {
                    var owner = io.tapstate.spi.store.RequiredNoteOwner.forNode(1,
                            new io.tapstate.core.model.PipelineNode(pipelineId, sink),
                            io.tapstate.core.model.PipelineNode.Purpose.SYNC, 1);
                    assertThat(domain.requiredNotes().open(owner).generation()).isOne();
                }
            }
            assertThat(revision(database)).isEqualTo(4);
        });
    }

    @Test
    void readdingARemovedNodeCannotRecreateAMissingScopeOverRetainedOriginOrNotes() {
        withBound((domain, database) -> {
            Resource original = capturePipeline("flow");
            domain.artifacts().saveAll(List.of(source("src", "secret"), original));
            var owner = io.tapstate.spi.store.RequiredNoteOwner.forNode(1,
                    new io.tapstate.core.model.PipelineNode("flow", "src"),
                    io.tapstate.core.model.PipelineNode.Purpose.CAPTURE, 1);
            // Preserve an original context before simulating the control-record loss.
            var old = domain.requiredNotes().initialize(owner);
            domain.requiredNotes().prepareOrigin(old,
                    new io.tapstate.spi.store.RequiredNoteOrigin("mongodb", "a".repeat(64), new byte[]{1}));
            var current = domain.requiredNotes().clear(old, false);
            domain.requiredNotes().compareAndSet(current, "identity", 0, new byte[]{2}, false);
            Resource removed = pipeline("flow");
            domain.artifacts().replace("flow", CanonicalHash.of(original), removed);
            SystemCollections.PDK_NOTE_SCOPES.on(database).deleteOne(new Document("ownerId", "flow"));
            long before = revision(database);
            assertThatThrownBy(() -> domain.artifacts().replace("flow", CanonicalHash.of(removed), original))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(IoError.NOTE_SCOPE_UNAVAILABLE));
            assertThat(revision(database)).isEqualTo(before);
            assertThat(domain.artifacts().get("flow")).contains(removed);
            assertThatThrownBy(() -> domain.requiredNotes().read(old, "identity"))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(IoError.NOTE_SCOPE_UNAVAILABLE));
        });
    }

    @Test
    void newPrivateScopesRequireTheExistingGlobalBindingScope() {
        withBound((domain, database) -> {
            SystemCollections.PDK_NOTE_SCOPES.on(database).deleteOne(new Document("ownerKind", "GLOBAL"));
            long before = revision(database);
            assertThatThrownBy(() -> domain.artifacts().saveAll(List.of(source("src", "secret"), capturePipeline("flow"))))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(IoError.NOTE_SCOPE_UNAVAILABLE));
            assertThat(domain.artifacts().get("flow")).isEmpty();
            assertThat(domain.artifacts().get("src")).isEmpty();
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(database).countDocuments()).isZero();
            assertThat(revision(database)).isEqualTo(before);
        });
    }

    @Test
    void aRunningSharedReaderFencesSourceOffButARunningDirectReaderAllowsIt() {
        withBound((domain, database) -> {
            String source = """
                    version: tapstate/v1
                    kind: source
                    id: src
                    connector: mongodb
                    mode: cdc
                    tables: [orders]
                    srs: { enabled: true }
                    """;
            String pipeline = """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: [{ id: src, srs: true }]
                    """;
            var enabled = PARSER.parse(source);
            var disabled = PARSER.parse(source.replace("enabled: true", "enabled: false"));
            var shared = PARSER.parse(pipeline);
            var direct = PARSER.parse(pipeline.replace("srs: true", "srs: false"));
            domain.artifacts().saveAll(List.of(enabled, shared));
            domain.prepareSrsReplicaSettings();
            var cache = domain.bindings().cachePreparation().orElseThrow().businessScope();
            var scope = new PipelineIntentScope(cache.clusterId(), cache.bindingVersion(), cache.cacheIncarnation(), "flow", 1);
            String sharedHash = CanonicalHash.of(shared);
            assertThat(domain.intents().compareAndSet(scope, 0, new DesiredState("flow", PipelineState.RUNNING, sharedHash))).isTrue();
            long before = revision(database);
            String enabledHash = CanonicalHash.of(enabled);
            assertThatThrownBy(() -> domain.artifacts().replace("src", enabledHash, disabled))
                    .isInstanceOfSatisfying(TapstateException.class, rejected -> {
                        assertThat(rejected.code()).isEqualTo(IoError.SRS_LOG_HAS_RUNNING_CONSUMERS);
                        assertThat(rejected.args()).containsEntry("pipelines", List.of("flow"));
                    });
            assertThatThrownBy(() -> domain.artifacts().delete("src", enabledHash))
                    .isInstanceOfSatisfying(TapstateException.class, rejected -> {
                        assertThat(rejected.code()).isEqualTo(IoError.SRS_LOG_HAS_RUNNING_CONSUMERS);
                        assertThat(rejected.args()).containsEntry("pipelines", List.of("flow"));
                    });
            assertThat(domain.artifacts().get("src")).hasValueSatisfying(saved ->
                    assertThat(((io.tapstate.core.model.SourceResource) saved).srsEnabled()).isTrue());
            assertThat(revision(database)).isEqualTo(before);

            assertThat(domain.intents().compareAndSet(scope, 1, new DesiredState("flow", PipelineState.PAUSED, sharedHash))).isTrue();
            assertThat(domain.artifacts().replace("flow", sharedHash, direct)).isEqualTo(ArtifactMutation.REPLACED);
            assertThat(domain.intents().compareAndSet(scope, 2, new DesiredState("flow", PipelineState.RUNNING,
                    CanonicalHash.of(direct)))).isTrue();
            assertThat(domain.artifacts().replace("src", enabledHash, disabled)).isEqualTo(ArtifactMutation.REPLACED);
            assertThat(domain.artifacts().get("src")).hasValueSatisfying(saved ->
                    assertThat(((io.tapstate.core.model.SourceResource) saved).srsEnabled()).isFalse());
        });
    }

    @Test
    void routeWritesLoseToStartFromAnotherConfigurationClient() {
        routeWritesLoseToAStartOrResumeFromAnotherConfigurationClient(PipelineState.STOPPED);
    }

    @Test
    void routeWritesLoseToResumeFromAnotherConfigurationClient() {
        routeWritesLoseToAStartOrResumeFromAnotherConfigurationClient(PipelineState.PAUSED);
    }

    private void routeWritesLoseToAStartOrResumeFromAnotherConfigurationClient(PipelineState quiescent) {
        withBound((domain, database) -> {
            String pipeline = "flow";
            var source = PARSER.parse("""
                    version: tapstate/v1
                    kind: source
                    id: src
                    connector: mongodb
                    mode: cdc
                    tables: [orders]
                    srs: { enabled: true }
                    """);
            String sharedYaml = """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: [{ id: src, srs: true }]
                    """;
            var shared = PARSER.parse(sharedYaml);
            var direct = PARSER.parse(sharedYaml.replace("srs: true", "srs: false"));
            domain.artifacts().saveAll(List.of(source, shared));
            String originalHash = CanonicalHash.of(shared);
            var cache = domain.bindings().cachePreparation().orElseThrow().businessScope();
            var scope = new PipelineIntentScope(cache.clusterId(), cache.bindingVersion(), cache.cacheIncarnation(), pipeline, 1);
            assertThat(domain.intents().compareAndSet(scope, 0, new DesiredState(pipeline, quiescent, originalHash))).isTrue();
            var now = Instant.parse("2026-12-05T00:00:00Z");
            var draft = new PipelineDraft(pipeline, 1, 1, PipelineDraft.Mode.DAG, "Flow", null,
                    new PipelineDraft.Graph(List.of(), List.of(), new PipelineDraft.Viewport(0, 0, 1)),
                    null, originalHash, null, null, now, now, "author");
            assertThat(domain.drafts().create(draft)).isEqualTo(PipelineDraftMutation.CREATED);
            var apply = ArtifactWrite.replaceOnly(direct, originalHash);
            var publish = new PipelineDraft.Publication(pipeline, draft.revision(), originalHash, direct,
                    CanonicalHash.of(direct), now, "author");
            assertThat(domain.intents().load(pipeline).orElseThrow().desired().targetState()).isEqualTo(quiescent);

            var running = new DesiredState(pipeline, PipelineState.RUNNING, originalHash);
            try (var other = MongoConfigurationDomain.open(settings(configurationUri(database)), "cluster-a")) {
                boolean committed = quiescent == PipelineState.STOPPED
                        ? other.intents().compareAndSetExplicitStart(scope, 1, running)
                        : other.intents().compareAndSet(scope, 1, running);
                assertThat(committed).isTrue();
            }
            long acceptedRevision = revision(database);
            assertThatThrownBy(() -> domain.artifacts().writeAll(List.of(apply)))
                    .isInstanceOfSatisfying(TapstateException.class,
                            refused -> assertThat(refused.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
            assertThatThrownBy(() -> domain.drafts().publish(publish))
                    .isInstanceOfSatisfying(TapstateException.class,
                            refused -> assertThat(refused.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
            assertThat(domain.artifacts().get(pipeline)).contains(shared);
            assertThat(domain.drafts().get(pipeline)).contains(draft);
            assertThat(domain.intents().load(pipeline).orElseThrow().desired()).isEqualTo(running);
            assertThat(revision(database)).isEqualTo(acceptedRevision);
        });
    }

    @Test
    void publishingADependentFencesAStaleReplicaKeyEdit() {
        publishedReplicaDependentAndRowKeyChangeUseTheSameConfigurationRevision(true);
    }

    @Test
    void editingTheReplicaKeyFencesAStaleDependencyRevision() {
        publishedReplicaDependentAndRowKeyChangeUseTheSameConfigurationRevision(false);
    }

    private void publishedReplicaDependentAndRowKeyChangeUseTheSameConfigurationRevision(boolean publishFirst) {
        withBound((domain, database) -> {
            var input = PARSER.parse("""
                    version: tapstate/v1
                    kind: source
                    id: src
                    connector: mongodb
                    mode: cdc
                    tables: [orders]
                    srs: {enabled: true}
                    """);
            var dependent = (io.tapstate.core.model.PipelineResource) PARSER.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: replica_dependent
                    source: [{id: src, srs: true}]
                    settings: {read_mode: snapshot_and_cdc}
                    transforms:
                      - id: totals
                        from: [orders]
                        type: aggregate
                        key: [oid]
                        groupBy: {name: $name}
                        fields:
                          event_count: {count: true}
                    serve: {from: totals, sync: [{source: views, write_mode: append}]}
                    """);
            assertThat(domain.artifacts().create(input)).isEqualTo(ArtifactMutation.CREATED);
            domain.prepareSrsReplicaSettings();
            var settings = domain.srsReplicaSettings();
            var identity = new io.tapstate.spi.store.SrsReplicaSettingsStore.Identity("src", "capture", "sales", "", "orders");
            var oldKey = new io.tapstate.spi.store.SrsReplicaSettingsStore.RowKey(
                    io.tapstate.spi.store.SrsReplicaSettingsStore.KeyKind.DISCOVERED, List.of("_id"));
            var newKey = new io.tapstate.spi.store.SrsReplicaSettingsStore.RowKey(
                    io.tapstate.spi.store.SrsReplicaSettingsStore.KeyKind.SELECTED, List.of("oid", "name"));
            var original = settings.compareAndSave(identity, settings.configurationRevision(), true, oldKey).orElseThrow();
            long readRevision = settings.configurationRevision();
            var rows = SystemCollections.SRS_REPLICA_SETTINGS.on(database);
            var before = rows.find().first();

            try (var publisher = MongoConfigurationDomain.open(settings(configurationUri(database)), "cluster-a")) {
                var observedSettings = publisher.srsReplicaSettings();
                assertThat(observedSettings.configurationRevision()).isEqualTo(readRevision);
                assertThat(observedSettings.get(identity)).contains(original);
                assertThat(publisher.artifacts().get(dependent.id())).isEmpty();
                if (publishFirst) {
                    assertThat(publisher.artifacts().create(dependent)).isEqualTo(ArtifactMutation.CREATED);
                    assertThat(settings.configurationRevision()).isEqualTo(readRevision + 1);
                    assertThat(settings.compareAndSave(identity, readRevision, true, newKey)).isEmpty();
                    assertThat(settings.configurationRevision()).isEqualTo(readRevision + 1);
                    assertThat(observedSettings.get(identity)).contains(original);
                    assertThat(rows.find().first()).isEqualTo(before);
                } else {
                    var accepted = settings.compareAndSave(identity, readRevision, true, newKey).orElseThrow();
                    assertThat(accepted.keyVersion()).isEqualTo(original.keyVersion() + 1);
                    assertThat(accepted.rowKey()).isEqualTo(newKey);
                    assertThat(observedSettings.configurationRevision()).isEqualTo(readRevision + 1);
                    assertThat(observedSettings.get(identity)).contains(accepted);
                    assertThat(publisher.artifacts().create(dependent)).isEqualTo(ArtifactMutation.CREATED);
                    assertThat(settings.configurationRevision()).isEqualTo(readRevision + 2);
                    assertThat(observedSettings.get(identity)).contains(accepted);
                }

                var saved = (io.tapstate.core.model.PipelineResource) publisher.artifacts().get(dependent.id()).orElseThrow();
                var savedInput = publisher.artifacts().get(input.id()).orElseThrow();
                assertThat(io.tapstate.core.dsl.SharedReplicaInputs.resolve(saved, Map.of(input.id(), savedInput)))
                        .containsExactly(new io.tapstate.core.dsl.SharedReplicaInputs.Dependency("src", "orders", "aggregate"));
                assertThat(rows.countDocuments()).isOne();
            }
        });
    }

    private static Resource capturePipeline(String id) {
        return PARSER.parse("version: tapstate/v1\nkind: pipeline\nid: " + id + "\nsource: src\n");
    }

    private static Resource servedPipeline(String id) {
        return PARSER.parse("version: tapstate/v1\nkind: pipeline\nid: " + id
                + "\nsource: src\nserve: {use: reusable, from: src.orders}\n");
    }

    private static void withBound(BoundScenario scenario) {
        try (MongoClient admin = MongoClients.create(MONGO.getReplicaSetUrl())) {
            MongoDatabase database = admin.getDatabase("reserved_scopes_" + UUID.randomUUID().toString().replace("-", ""));
            try (var domain = MongoConfigurationBootstrap.prepare(settings(configurationUri(database)),
                    "cluster-a", "installation-a", "setup-a", 1)) {
                domain.bindings().commit(new io.tapstate.spi.store.StorageSetupScope("cluster-a", "installation-a", "setup-a", 1),
                        io.tapstate.spi.store.StorageBinding.Mode.OP,
                        new io.tapstate.spi.store.StorageBinding.Connection(
                                io.tapstate.spi.store.StorageBinding.Connection.Kind.MONGODB,
                                "mongodb://cache.invalid/cache?tls=true", "cache", null),
                        (io.tapstate.core.model.SourceResource) source("views", "secret"));
                scenario.run(domain, database);
            } finally { database.drop(); }
        }
    }

    @FunctionalInterface
    private interface BoundScenario { void run(MongoConfigurationDomain domain, MongoDatabase database); }

    private static void installConfigFacts(MongoDatabase database) {
        SystemCollections.STORAGE_SETUP.on(database).insertOne(new Document("_id", "cluster")
                .append("clusterId", "cluster-a").append("installationId", "installation-a")
                .append("operationId", "setup-a").append("generation", 1L).append("phase", MongoConfigurationBootstrap.PREPARED));
        MongoStorageBindingStore.prepareIndex(database);
        MongoConfigurationDraftStore.prepareIndexes(database);
        MongoRequiredDeadLetterStore.prepareIndexes(database);
        SystemCollections.CONFIG_CLUSTER_IDENTITY.on(database).insertOne(new Document("_id", "cluster")
                .append("clusterId", "cluster-a").append("layoutId", MongoConfigurationDomain.LAYOUT)
                .append("bindingVersion", 0L));
        assertThat(SystemCollections.SCHEMA_MIGRATIONS.on(database).find(new Document("_id", "config")).first())
                .isEqualTo(new Document("_id", "config").append("installedVersion", 1));
        byte[] key = new byte[32];
        SystemCollections.CLUSTER_KEYS.on(database).insertOne(new Document("_id", "cluster")
                .append("clusterId", "cluster-a").append("formatVersion", 1)
                .append("keyId", SourceConfigCipher.fingerprint(key))
                .append("material", Base64.getUrlEncoder().withoutPadding().encodeToString(key)));
    }

    private static String configurationUri(MongoDatabase database) {
        return MONGO.getReplicaSetUrl(database.getName());
    }

    private static MongoConnectionSettings settings(String uri) {
        return new MongoConnectionSettings(uri, null, Duration.ofSeconds(5));
    }

    private static long revision(MongoDatabase database) {
        return SystemCollections.CONFIGURATION_VERSION.on(database).find().first().getLong("revision");
    }

    @Test
    void typedBatchReadableInventoryMatchesRequestedIdsCapturesDefaultAndRejectsDamagedRow() {
        withConfigurationStore((store, database) -> {
            store.save(source("src-a", "secret-a"));
            store.save(source("src-b", "secret-b"));
            store.save(source("src-unrelated", "secret-u"));
            SystemCollections.SOURCES.on(database).updateOne(
                    new Document("_id", "src-b"),
                    new Document("$set", new Document("systemRole", MongoStorageBindingStore.DEFAULT_ROLE)));

            var empty = store.readableInventory("source", java.util.Set.of());
            assertThat(empty.resources()).isEmpty();
            assertThat(store.readableInventory("unknown", java.util.Set.of("src-a")).resources()).isEmpty();

            var batch = store.readableInventory("source", java.util.Set.of("src-a", "src-b", "src-missing"));
            assertThat(batch.resources()).extracting(Resource::id).containsExactlyInAnyOrder("src-a", "src-b");
            assertThat(batch.exactLookupIds()).containsExactlyInAnyOrder("src-a", "src-b");
            assertThat(batch.managedDefaultSourceId()).contains("src-b");

            var transforms = SystemCollections.TRANSFORM_DEFINITIONS.on(database);
            String transformCollection = transforms.getNamespace().getCollectionName();
            transforms.drop();
            database.createCollection(transformCollection, new com.mongodb.client.model.CreateCollectionOptions()
                    .collation(com.mongodb.client.model.Collation.builder().locale("en")
                            .collationStrength(com.mongodb.client.model.CollationStrength.SECONDARY).build()));
            transforms.insertOne(new Document("_id", "SRC-A").append("kind", "transform"));
            var ambiguous = store.readableInventory("source", java.util.Set.of("src-a", "src-b"));
            assertThat(ambiguous.resources()).extracting(Resource::id).containsExactlyInAnyOrder("src-a", "src-b");
            assertThat(ambiguous.exactLookupIds()).doesNotContain("src-a");
            assertThatThrownBy(() -> store.get("src-a")).isInstanceOfSatisfying(TapstateException.class,
                    e -> assertThat(e.args()).containsEntry("field", "identity"));

            SystemCollections.SOURCES.on(database).updateOne(
                    new Document("_id", "src-a"), new Document("$set", new Document("body", "corrupted")));
            assertThatThrownBy(() -> store.readableInventory("source", java.util.Set.of("src-a", "src-b")))
                    .isInstanceOfSatisfying(TapstateException.class,
                            e -> assertThat(e.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
        });
    }

    private static Resource source(String id, String secret) {
        return PARSER.parse("""
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config:
                  password: %s
                """.formatted(id, secret));
    }

    private static Resource definition(String kind, String id) {
        String body = switch (kind) {
            case "transform" -> "type: filter\nexpr: \"true\"\n";
            case "view" -> "primary_key: id\n";
            case "serve" -> "";
            default -> throw new IllegalArgumentException("definition kind required");
        };
        return PARSER.parse("version: tapstate/v1\nkind: " + kind + "\nid: " + id + "\n" + body);
    }

    private static Resource pipeline(String id) {
        return PARSER.parse("""
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: []
                """.formatted(id));
    }

    private static void withConfigurationStore(Scenario scenario) {
        withStore((store, database) -> {
                SystemCollections.CONFIG_CLUSTER_IDENTITY.on(database).insertOne(new Document("_id", "cluster")
                        .append("clusterId", "fixture-cluster").append("layoutId", MongoConfigurationDomain.LAYOUT));
                SystemCollections.CLUSTER_KEYS.on(database).insertOne(new Document("_id", "cluster").append("clusterId", "fixture-cluster")
                        .append("formatVersion", 1).append("keyId", SourceConfigCipher.fingerprint(new byte[32]))
                        .append("material", java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[32])));
            scenario.run(store, database);
        });
    }

    private static void withStore(Scenario scenario) {
        try (MongoClient client = MongoClients.create(MONGO.getReplicaSetUrl())) {
            MongoDatabase database = client.getDatabase("config_split_" + UUID.randomUUID().toString().replace("-", ""));
            try {
                SystemCollections.CONFIGURATION_VERSION.on(database).insertOne(
                        new Document("_id", ConfigurationVersion.ID).append("revision", 0L));
                SystemCollections.SCHEMA_MIGRATIONS.on(database).insertOne(new Document("_id", "config").append("installedVersion", 1));
                scenario.run(new MongoConfigurationArtifactStore(client, database,
                        new SourceConfigCipher(new byte[32])), database);
            } catch (Exception error) {
                throw new AssertionError(error);
            } finally {
                database.drop();
            }
        }
    }

    @FunctionalInterface
    private interface Scenario {
        void run(MongoConfigurationArtifactStore store, MongoDatabase database) throws Exception;
    }
}
