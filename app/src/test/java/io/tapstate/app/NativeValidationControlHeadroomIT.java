package io.tapstate.app;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.*;
import io.tapstate.adapters.pdk.LocalConnectorArtifacts;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.TokenService;
import io.tapstate.core.model.*;
import io.tapstate.spi.store.*;
import io.tapstate.testsupport.RequiresDocker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import static org.assertj.core.api.Assertions.*;

/** HTTP control under two native COUNT holds, with a single-hold control for independent progress. */
@RequiresDocker
@SuppressWarnings({"rawtypes", "unchecked"})
class NativeValidationControlHeadroomIT {
    @Container static final MongoDBContainer MONGO = NativeValidationOwnerReservationsIT.MONGO;
    @Container static final MongoDBContainer BUSINESS = new MongoDBContainer("mongo:7.0")
            .withCommand("--replSet", "docker-rs", "--bind_ip_all", "--setParameter", "enableTestCommands=1");
    private static final List<String> PIPELINES = List.of("flow_a", "flow_b");
    @TempDir Path work;

    @Test @Timeout(120) void twoBlockedCountPipelinesKeepHttpProgressAndStopCapacity() throws Exception {
        verifyCountHeadroom(true);
    }

    @Test @Timeout(120) void unheldCountCompletesWhileTheOtherCountIsBlocked() throws Exception {
        verifyCountHeadroom(false);
    }

    private void verifyCountHeadroom(boolean holdBoth) throws Exception {
        var storage=NativeAppStorage.createOnPremWithAdmin(MONGO,"validation_headroom","admin","headroom-fixture-password");
        var configuration = new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5));
        try(var schema=MongoConfigurationDomain.prepareValidationSchema(configuration,storage.clusterId(),UUID.randomUUID());
            var cache=MongoCacheDomain.connect(new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,storage.cacheUri(),storage.cacheDatabase(),null),Duration.ofSeconds(5),"validation-headroom")){
            schema.prepareCache(cache);while(!schema.advance(20).ready()){}
        }
        // This preinstalled fixture must prepare the CONFIG handoff required by FULL admission.
        assertThat(MongoConfigurationDomain.prepareValidationAlerts(configuration, storage.clusterId(),
                NativeAppStorage.INSTALLATION_ID, StorageBinding.Mode.OP, UUID.randomUUID()).ready()).isTrue();
        var data="headroom_data_"+UUID.randomUUID().toString().replace("-","");
        try(var observer=MongoClients.create(storage.configurationUri());var business=MongoClients.create(BUSINESS.getReplicaSetUrl())){
            business.getDatabase(data).getCollection("orders").insertOne(new Document("id",1L));
            business.getDatabase(data).getCollection("checked_orders").insertOne(new Document("id",1L));
            var admin=business.getDatabase("admin");
            try(var app=new SpringApplicationBuilder(Bootstrap.class).environment(CloudFixtureEnvironment.isolated()).run(
                    "--server.address=127.0.0.1","--server.port=0","--logging.level.root=ERROR","--tapstate.hz.member-port=0",
                    "--tapstate.hz.jet.cooperative-thread-count=4","--tapstate.store.mongo.uri="+storage.configurationUri(),
                    "--tapstate.connectors.seed-dir="+work.resolve("no-seeds"),"--tapstate.connectors.plugins-dir="+work.resolve("plugins"),
                    "--tapstate.control.auth.jwt-secret=validation-headroom-fixture-signing-key")){
                NativeAppStorage.awaitBusiness(app);var child=NativeAppStorage.business(app);
                var connector=child.getBean(LocalConnectorArtifacts.class)
                        .register(Files.readAllBytes(Path.of(Objects.requireNonNull(System.getProperty("tapstate.pdk.it.mongodb-jar")))),
                                RegistrationSource.REGISTER)
                        .registration().connectorId();
                var artifacts=child.getBean(ArtifactStore.class);
                artifacts.create(new SourceResource("target",null,connector,Map.of("uri",BUSINESS.getReplicaSetUrl(data),"database",data,"isUri",true),null,null,null,null));
                var http=RestClient.create("http://127.0.0.1:"+((WebServerApplicationContext)app).getWebServer().getPort());
                var token=child.getBean(TokenService.class).create(Scope.WRITE);var operations=new ArrayList<Map<String,Object>>();
                var nativeOperations=new ArrayList<io.tapstate.runtime.probe.ValidationOperation>();
                for (var pipeline : PIPELINES) {
                    var source = pipeline.equals(PIPELINES.getFirst()) ? "input" : "input_b";
                    var uri = BUSINESS.getReplicaSetUrl(data);
                    uri += (uri.contains("?") ? "&" : "?") + "appName=" + pipeline;
                    artifacts.create(new SourceResource(source,null,connector,
                            Map.of("uri",uri,"database",data,"isUri",true),SourceMode.SNAPSHOT,
                            List.of(TableRef.literal("orders")),null,null));
                    artifacts.create(new PipelineResource(pipeline,null,List.of(SourceRef.spec(source,false)),null,null,
                            new ServeBlock.Inline("serve",FromClause.list(FromRef.literal(source + ".orders")),List.of(new SyncElement("out","target",null,new RenameSpec(null,null,"checked_",null),null)),null,null),null,null));
                    var input=Map.of("pipelineId",pipeline,"taskId","full","expectedRevision","0","method","COUNT",
                            "mappings",List.of(Map.of("mappingId","orders","outputId","out","sourceId",source,"table","orders")),"confirmations",Map.of());
                    var evaluated=post(http,token,"evaluate",input);
                    var saved=post(http,token,"save",Map.of("input",input,"fingerprint",evaluated.get("fingerprint"),"commandId",UUID.randomUUID().toString(),"historyLimit",10,"scheduleEnabled",false));
                    assertThat(saved).containsEntry("outcome","APPLIED");
                    var command=UUID.randomUUID();
                    operations.add(Map.of("context",evaluated.get("context"),"pipeline",pipeline,"task","full","taskGeneration",saved.get("taskGeneration"),"revision","1","sequence","1","command",command.toString()));
                    nativeOperations.add(new io.tapstate.runtime.probe.ValidationOperation(child.getBean(NativeValidationStartCoordinator.class).context(),pipeline,"full",UUID.fromString((String)saved.get("taskGeneration")),1,1,command));
                }
                // Scheduled admission has separate coverage. Freeze its background activity so the
                // two original manual reservations, rather than an unrelated tick, own this scenario.
                child.getBean(NativeValidationScheduler.class).close();
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).until(()->child.getBean(ValidationMemberResources.Member.class).snapshot().metadataFrames()==0);
                var hold = new Document("failCommands", List.of("count")).append("namespace", data + ".orders")
                        .append("blockConnection", true).append("blockTimeMS", 20000);
                if (!holdBoth) hold.append("appName", PIPELINES.getFirst());
                long before = ((Number) admin.runCommand(new Document("configureFailPoint", "failCommand")
                        .append("mode", new Document("times", holdBoth ? 2 : 1))
                        .append("data", hold)).get("count")).longValue();
                try{
                    // Admit the actual production Jobs directly so transient START response frames cannot
                    // decide this control-headroom scenario before both long-lived reads exist.
                    var owners=child.getBean(NativeValidationOwnerReservations.class);var runs=child.getBean(NativeValidationRuns.class);
                    for(var original:nativeOperations){
                        var request=new ValidationOwnerRouter.Request(original.pipeline(),original.task(),original.taskGeneration(),1,1,"FULL",original.command(),NativeValidationStartCoordinator.runId(original));
                        var accepted=owners.reserve(request);assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
                        var start=owners.original(request,accepted.owner());var reservation=owners.take(start);
                        runs.start(start,new NativeValidationFullJob(reservation,child.getBean(io.tapstate.runtime.engine.validation.ValidationProcessorRegistry.class),
                                child.getBean(com.hazelcast.core.HazelcastInstance.class),child.getBean(ValidationMemberResources.class),runs,child.getBean(NativeValidationFullJob.Factory.class)));
                        if (holdBoth || original.pipeline().equals(PIPELINES.getFirst())) {
                            awaitCountArrival(admin, before + nativeOperations.indexOf(original) + 1);
                        }
                    }
                    var resources=child.getBean(ValidationMemberResources.Member.class);
                    if (!holdBoth) {
                        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                            assertThat(post(http, token, "progress", operations.getLast()))
                                    .containsEntry("state", "COMPLETED").containsEntry("drain", "DRAINED");
                            assertThat(post(http, token, "progress", operations.getFirst()))
                                    .containsEntry("state", "RUNNING").containsEntry("admitted", true);
                            assertThat(activeSourceCounts(admin, data)).contains(PIPELINES.getFirst());
                        });
                        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(40)).untilAsserted(() -> {
                            for (var operation : operations) {
                                assertThat(post(http, token, "progress", operation))
                                        .containsEntry("state", "COMPLETED").containsEntry("drain", "DRAINED");
                            }
                            assertThat(resources.snapshot().metadataFrames()).isZero();
                        });
                    } else {
                        // This server-owned barrier proves both native count commands entered before HTTP control.
                        awaitCountArrival(admin, before + 2);
                        assertThat(activeSourceCounts(admin, data)).containsAll(PIPELINES);
                        var first=operations.getFirst();
                        var progress=http.post().uri("/api/validation:progress").header("Authorization","Bearer "+token).contentType(MediaType.APPLICATION_JSON).body(first)
                                .exchange((request,response)->Map.entry(response.getStatusCode().value(),response.bodyTo(Map.class)));
                        assertThat(progress.getKey()).as("actual control response: %s",progress.getValue()).isEqualTo(200);
                        assertThat(progress.getValue()).containsEntry("admitted",true).containsEntry("controlUnknown",false);
                        assertThat(resources.snapshot().metadataFrames()).isEqualTo(2);
                        assertThat(post(http,token,"stop",first)).containsEntry("admitted",true).containsEntry("controlUnknown",false);
                        // The other blocked native command must still belong to its original run.
                        assertThat(post(http,token,"progress",operations.getLast())).containsEntry("admitted",true).containsEntry("state","RUNNING");
                        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(40)).untilAsserted(()->{
                            assertThat(post(http,token,"progress",first)).containsEntry("state","STOPPED").containsEntry("drain","DRAINED");
                            assertThat(post(http,token,"progress",operations.getLast())).containsEntry("state","COMPLETED").containsEntry("drain","DRAINED");
                            assertThat(resources.snapshot().metadataFrames()).isZero();
                        });
                    }
                } finally {
                    admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                }
                if (!holdBoth) return;

                var rootInput=Map.of("pipelineId","flow_a","taskId","rows","expectedRevision","0","method","FULL_COLUMN",
                        "mappings",List.of(Map.of("mappingId","orders","outputId","out","sourceId","input","table","orders")),
                        "confirmations",Map.of("orders",Map.of("id",UUID.randomUUID().toString(),"fields",List.of(Map.of("source","id","target","id")))));
                var evaluated=post(http,token,"evaluate",rootInput);
                var saved=post(http,token,"save",Map.of("input",rootInput,"fingerprint",evaluated.get("fingerprint"),"commandId",UUID.randomUUID().toString(),"historyLimit",10,"scheduleEnabled",false));
                assertThat(saved).containsEntry("outcome","APPLIED");
                var coordinator=child.getBean(NativeValidationStartCoordinator.class);
                var original=new io.tapstate.runtime.probe.ValidationOperation(coordinator.context(),"flow_a","rows",UUID.fromString((String)saved.get("taskGeneration")),1,1,UUID.randomUUID());
                var hz=child.getBean(com.hazelcast.core.HazelcastInstance.class);int jobs=hz.getJet().getJobs().size();
                // A held response and a maintenance caller must leave room for the complete root
                // allocation. Observing Job creation here does not allocate another response frame.
                try(var maintenance=child.getBean(ValidationMemberResources.Member.class).admitMaintenanceMetadata();var response=coordinator.start(original)){
                    assertThat(response.value().outcome()).isIn(io.tapstate.runtime.probe.ValidationOperation.Outcome.PENDING,io.tapstate.runtime.probe.ValidationOperation.Outcome.ACCEPTED);
                    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(8)).untilAsserted(()->assertThat(hz.getJet().getJobs()).hasSize(jobs+1));
                }
                var rootOperation=Map.of("context",evaluated.get("context"),"pipeline","flow_a","task","rows","taskGeneration",saved.get("taskGeneration"),"revision","1","sequence","1","command",original.command().toString());
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(20)).untilAsserted(()->
                        assertThat(post(http,token,"progress",rootOperation)).containsEntry("state","COMPLETED").containsEntry("drain","DRAINED"));

            }finally{business.getDatabase(data).drop();for(var name:List.of(storage.configurationDatabase(),storage.cacheDatabase(),storage.masterDatabase()))observer.getDatabase(name).drop();}
        }
    }
    private static List<String> activeSourceCounts(MongoDatabase admin, String database) {
        return admin.aggregate(List.of(
                new Document("$currentOp", new Document("allUsers", true).append("truncateOps", false)),
                new Document("$match", new Document("active", true).append("command.$db", database)
                        .append("command.count", "orders"))))
                .map(operation -> operation.getString("appName")).into(new ArrayList<>());
    }

    private static void awaitCountArrival(MongoDatabase admin, long expected) {
        admin.runCommand(new Document("waitForFailPoint", "failCommand")
                .append("timesEntered", expected).append("maxTimeMS", 10000));
    }

    private static Map<String,Object> post(RestClient http,String token,String action,Map<String,?> body){
        return http.post().uri("/api/validation:"+action).header("Authorization","Bearer "+token).contentType(MediaType.APPLICATION_JSON).body(body).retrieve().body(Map.class);
    }
}
