package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.sun.jdi.LongValue;
import com.sun.jdi.ObjectReference;
import com.sun.jdi.StringReference;
import com.sun.jdi.VirtualMachine;
import com.sun.jdi.event.BreakpointEvent;
import com.sun.jdi.event.EventSet;
import com.sun.jdi.request.EventRequest;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.testsupport.RequiresDocker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

/** Two real Mongo consumers retain one native capture while one explicitly replaces its own state. */
@RequiresDocker
class ThreeLayerSharedCaptureIT {
    @Container private static final MongoDBContainer CONFIG = mongo();
    @Container private static final MongoDBContainer CACHE = mongo();
    @Container private static final MongoDBContainer DATA = mongo()
            .withCommand("--replSet", "docker-rs", "--bind_ip_all", "--setParameter", "enableTestCommands=1");
    private static final Duration BOUND = Duration.ofSeconds(90);
    @TempDir Path work;

    @BeforeAll static void requireConnector() { RealConnectorGate.require("mongodb"); }

    @Test @Timeout(300)
    void everyMemberEndsTheOriginalSharedTenuresWithoutResettingTheUnrelatedReaderOrLosingAQuietTable() throws Exception {
        // Exercise owner replacement with complete old keys in the shared capture.
        multiMemberSharedRecovery(false, true, false);
    }

    @Test @Timeout(300)
    void completedMultiMemberSharedRecoveryStillExposesTheStoppedReaders() throws Exception {
        multiMemberSharedRecovery(true, false, false);
    }

    @Test @Timeout(180)
    void aReaderStartsWhenItsSharedOriginPublishesBeforeThePlanningDeadline() throws Exception {
        multiMemberSharedRecovery(false, true, true);
    }

    private void multiMemberSharedRecovery(boolean stopAfterRecovery, boolean preImage, boolean checkOriginDeadline) throws Exception {
        boolean overlap = checkOriginDeadline || preImage && Boolean.getBoolean("tapstate.e2e.probe.pending-shared-origin");
        String probeAgent = "-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=127.0.0.1:0";
        // Member JVMs inherit JAVA_TOOL_OPTIONS from the reproduction command.
        List<String> inheritedOptions = List.of(System.getenv().getOrDefault("JAVA_TOOL_OPTIONS", "").split("\\s+"));
        List<String> probeJvmOptions = overlap && !inheritedOptions.contains(probeAgent) ? List.of(probeAgent) : List.of();
        String suffix=UUID.randomUUID().toString().replace("-","");String clusterId="shared-members-"+suffix;
        String configDb="members_cfg_"+suffix,cacheDb="members_cache_"+suffix,configUri=CONFIG.getReplicaSetUrl(configDb);
        String sourceUri=DATA.getReplicaSetUrl("members_source_"+suffix),secondUri=DATA.getReplicaSetUrl("members_second_"+suffix);
        String aUri=DATA.getReplicaSetUrl("members_a_"+suffix),bUri=DATA.getReplicaSetUrl("members_b_"+suffix),cUri=DATA.getReplicaSetUrl("members_c_"+suffix);
        NativeMongoStorageFixture.prepare(configUri,new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                CACHE.getReplicaSetUrl(cacheDb),cacheDb,null),aUri,clusterId);
        var nodes=List.of("shared-a","shared-b","shared-c");var source=EndpointAddress.uri(sourceUri);var second=EndpointAddress.uri(secondUri);
        var a=EndpointAddress.uri(aUri);var b=EndpointAddress.uri(bUri);var c=EndpointAddress.uri(cUri);
        try(var mongo=new MongoEndpoints();var cacheClient=MongoClients.create(CACHE.getReplicaSetUrl());var configClient=MongoClients.create(CONFIG.getReplicaSetUrl());
                var cluster=PartitionableCluster.startPrepared(configUri,clusterId,nodes,NativeMongoStorageFixture.USER,NativeMongoStorageFixture.PASSWORD,
                        List.of("--tapstate.hz.jet.cooperative-thread-count=2","--SDK_STATUS_SENDER_ENABLED=false",
                                "--logging.level.io.tapstate.app.HazelcastOperatorReadiness=DEBUG","--logging.level.io.tapstate.app.PipelineActuationOwnership=DEBUG",
                                "--tapstate.connectors.seed-dir="+work.resolve("no-member-seeds")),
                        probeJvmOptions)) {
            for(String node:nodes) {
                Await.until(node+" to admit the original native business storage",BOUND,
                        () -> "READY".equals(cluster.member(node).storageStatus().get("businessPhase")),() -> String.valueOf(cluster.member(node).storageStatus()));
                assertThat(cluster.awaitExactly(node,3,BOUND)).containsExactlyInAnyOrderElementsOf(nodes);
            }
            var beforeRoster=cluster.member(nodes.getFirst()).clusterMembers();assertThat(beforeRoster).hasSize(3);
            assertThat(beforeRoster).extracting(ClusterMemberFacts::bootId).doesNotHaveDuplicates().allSatisfy(value -> assertThat(value).isNotBlank());
            assertThat(beforeRoster).extracting(ClusterMemberFacts::memberUuid).doesNotHaveDuplicates().allSatisfy(value -> assertThat(value).isNotBlank());
            for(String node:nodes)assertThat(cluster.member(node).clusterMembers()).containsExactlyInAnyOrderElementsOf(beforeRoster);
            mongo.seed(source,"orders",SeedRows.generated(8));mongo.seed(source,"quiet",SeedRows.generated(1));mongo.seed(second,"items",SeedRows.generated(5));
            var control=cluster.member(nodes.getFirst());control.registerConnector("mongodb",ConnectorJars.bytesFor("mongodb"));
            var resources=new LinkedHashMap<String,String>();resources.put("views.tap.yml",control.artifact("views").orElseThrow().canonicalForm());
            resources.put("input.tap.yml",source("input",sourceUri,"orders, quiet",preImage));resources.put("second.tap.yml",source("second",secondUri,"items",preImage));
            resources.put("target_b.tap.yml",target("target_b",bUri));resources.put("target_c.tap.yml",target("target_c",cUri));
            resources.put("reader_a.tap.yml",pipeline("reader_a",List.of("input","second"),"views",List.of("orders","quiet","items"),preImage));
            resources.put("reader_b.tap.yml",pipeline("reader_b",List.of("input"),"target_b",List.of("orders","quiet"),preImage));
            resources.put("reader_c.tap.yml",pipeline("reader_c",List.of("second"),"target_c",List.of("items"),preImage));
            control.apply(resources);control.discoverSchema("input","mongodb",sourceSettings(sourceUri, preImage));
            control.discoverSchema("second","mongodb",sourceSettings(secondUri, preImage));
            control.lifecycle("reader_c",LifecycleVerb.START);awaitRows(mongo,second,c,"items",BOUND);
            if (overlap) {
                startDuringOriginPublication(cluster, nodes, control, configClient.getDatabase(configDb), checkOriginDeadline);
            } else {
                control.lifecycle("reader_a", LifecycleVerb.START);
            }
            awaitRows(mongo,source,a,BOUND);awaitRows(mongo,source,a,"quiet",BOUND);awaitRows(mongo,second,a,"items",BOUND);
            if (!overlap) control.lifecycle("reader_b",LifecycleVerb.START);
            awaitRows(mongo,source,b,BOUND);awaitRows(mongo,source,b,"quiet",BOUND);
            if (checkOriginDeadline) return;
            var cache=cacheClient.getDatabase(cacheDb);var config=configClient.getDatabase(configDb);
            String canonical=membership(cache,"reader_b","input").get("_id",Document.class).getString("chain");
            String keptChain=membership(cache,"reader_c","second").get("_id",Document.class).getString("chain");
            var keptRoot=cache.getCollection("srs_chains").find(new Document("_id",keptChain)).first();
            var keptModels=cache.getCollection("srs_models").find(new Document("_id.chain",keptChain)).sort(new Document("_id",1)).into(new ArrayList<>());
            var cMember=membership(cache,"reader_c","second");var cOffset=offset(cache,keptChain,"reader_c","second");
            long cExecution=Await.answered("C's original multi-member execution",BOUND,() -> control.executionGenerationOf("reader_c"));
            for(String id:List.of("reader_a","reader_b")) {
                control.stop(id,false);Await.until(id+" to stop across the original members",BOUND,
                        () -> control.state(id).filter(PipelineState.STOPPED::equals).isPresent(),() -> control.failureCode(id).toString());
            }
            var claims = cache.getCollection("workload_claims");
            var remoteClaim=claims.find(new Document("resourceType","PIPELINE_ACTUATION").append("resourceId","reader_a")
                    .append("$expr",new Document("$gt",List.of("$leaseUntil","$$NOW")))).first();assertThat(remoteClaim).isNotNull();
            List<Document> originalClaims = List.of();
            if (stopAfterRecovery) {
                var readerBClaim = claims.find(new Document("resourceType", "PIPELINE_ACTUATION")
                        .append("resourceId", "reader_b")).first();
                assertThat(readerBClaim).as("original claim for reader_b").isNotNull();
                originalClaims = List.of(remoteClaim, readerBClaim);
            }
            String originalOwner=remoteClaim.getString("ownerNodeId");assertThat(nodes).contains(originalOwner);
            String requester=nodes.stream().filter(node -> !node.equals(originalOwner)).findFirst().orElseThrow();
            var recovery=cluster.member(requester);assertThat(requester).isNotEqualTo(originalOwner);
            var lost=cache.getCollection("srs_models").find(new Document("_id.chain",canonical)).into(new ArrayList<>());assertThat(lost).isNotEmpty();
            for(var model:lost)assertThat(cache.getCollection("srs_models").deleteOne(new Document("_id",model.get("_id"))).getDeletedCount()).isOne();
            Map<?,?> preview;
            try {preview=stopAfterRecovery?explicitSharedPreview(recovery,canonical,BOUND):explicitSharedPreview(recovery,canonical);}
            catch(RuntimeException|Error failed){captureDiagnostic(config,cache,canonical);throw failed;}
            assertThat(preview.get("affectedPipelineIds")).isEqualTo(List.of("reader_a","reader_b"));assertThat(preview.get("preflightCurrent")).isEqualTo(true);
            var beforeConfirmation=storage(recovery,"status",Map.of("operationId",preview.get("operationId")));
            assertThat(beforeConfirmation.get("phase")).isEqualTo("PLANNED");
            assertThat(beforeConfirmation.get("controlRevision")).isEqualTo(preview.get("controlRevision"));
            assertThat(beforeConfirmation.get("planHash")).isEqualTo(preview.get("planHash"));
            assertThat(config.getCollection("capture_preparations").countDocuments(new Document("currentRecovery.operationId",preview.get("operationId")))).isZero();
            assertThat(config.getCollection("operator_generations").countDocuments(new Document("sharedRecovery.operationId",preview.get("operationId")))).isZero();
            assertThat(cache.getCollection("srs_chains").find(new Document("_id",canonical)).first()).doesNotContainKey("recoveryControl");
            var ended=cache.getCollection("workload_claims").find(new Document("_id",remoteClaim.get("_id"))).first();assertThat(ended).isNotNull();
            for(String field:List.of("clusterId","resourceType","resourceId","ownerNodeId","ownerBootId","claimGeneration","executionGeneration","topologyRevision"))
                assertThat(ended.get(field)).as("the exact remotely ended tenure's %s",field).isEqualTo(remoteClaim.get(field));
            assertThat(ended.getDate("leaseUntil")).isBefore(remoteClaim.getDate("leaseUntil"));
            if(!stopAfterRecovery)assertThat(cache.getCollection("workload_claims").find(new Document("_id",remoteClaim.get("_id"))
                    .append("$expr",new Document("$gt",List.of(remoteClaim.getDate("leaseUntil"),"$$NOW"))))).isNotEmpty();
            assertThat(cache.getCollection("workload_claims").find(new Document("_id",remoteClaim.get("_id"))
                    .append("$expr",new Document("$gt",List.of("$leaseUntil","$$NOW")))).first()).isNull();
            mongo.update(second,"items",Map.of("id",2L),Map.of("seq",222L));awaitRows(mongo,second,c,"items",BOUND);
            storage(recovery,"confirm",Map.of("operationId",preview.get("operationId"),"planHash",preview.get("planHash"),
                    "controlRevision",preview.get("controlRevision"),"confirmed",true));
            var completed=Await.answered("every original member's verified shared recovery to complete",BOUND,() -> {
                var status=storage(recovery,"status",Map.of("operationId",preview.get("operationId")));
                if(status.get("executionErrorCode")!=null)throw new AssertionError("multi-member shared recovery failed: "+status);
                return "COMPLETE".equals(status.get("phase"))?Optional.of(status):Optional.empty();
            });
            var mapping=config.getCollection("capture_preparations").find(new Document("currentRecovery.operationId",preview.get("operationId"))).first();assertThat(mapping).isNotNull();
            var replacement=mapping.get("currentRecovery",Document.class);String physical=replacement.getString("physicalChain");
            assertThat(physical).isNotBlank().isNotEqualTo(canonical);assertThat(replacement).containsEntry("phase","READY");
            assertThat(cache.getCollection("srs_chains").find(new Document("_id",canonical)).first().get("recoveryControl",Document.class))
                    .containsEntry("operationId",preview.get("operationId")).containsEntry("phase","RETIRED").containsEntry("replacementChain",physical);
            if(stopAfterRecovery) {
                for (var originalClaim : originalClaims) {
                    String id = originalClaim.getString("resourceId");
                    var claimId = new Document("_id", originalClaim.get("_id"));
                    long originalGeneration = originalClaim.getLong("claimGeneration");
                    Await.until(id + " to acquire a claim after generation " + originalGeneration, BOUND, () -> {
                        var claim = claims.find(claimId).first();
                        return claim != null && claim.getLong("claimGeneration") > originalGeneration;
                    }, () -> String.valueOf(claims.find(claimId).first()));
                    var observed=Await.answered(id+" to publish its state after the shared recovery handoff",BOUND,() -> {
                        var response=control.sourceResponse("GET","/api/pipelines/"+id+"/status",null,null);
                        System.err.println("SHARED_RECOVERY_STOPPED_READER "+new Document("pipelineId",id)
                                .append("recoveryStatus",completed).append("httpStatus",response.statusCode()).append("statusBody",response.body())
                                .append("mapping",config.getCollection("operator_generations").find(new Document("_id",id)).first())
                                .append("checkpoint",cache.getCollection("pipeline_state").find(new Document("_id",id)).first())
                                .append("claims",cache.getCollection("workload_claims").find(new Document("resourceType","PIPELINE_ACTUATION").append("resourceId",id)).into(new ArrayList<>()))
                                .append("observations",cache.getCollection("pipeline_observation").find(new Document("pipelineId",id)).into(new ArrayList<>())).toJson());
                        return ControlPlane.interpretState(response.statusCode(),response.body(),id);
                    });
                    assertThat(observed).as("reader %s after shared recovery COMPLETE",id).isEqualTo(PipelineState.STOPPED);
                }
                return;
            }
            for(String id:List.of("reader_a","reader_b")) {
                var observed = Await.answered(id + " to publish its state after multi-member shared recovery", BOUND,
                        () -> control.state(id));
                assertThat(observed).isEqualTo(PipelineState.STOPPED);
                assertThat(config.getCollection("operator_generations").find(new Document("_id",id)).first()).containsEntry("stateGeneration",1L);
                assertThat(control.startExpectingRefusal(id).code()).isEqualTo(io.tapstate.spi.store.IoError.PIPELINE_STATE_REBUILD_REQUIRED.code());
            }
            kept(cache,keptChain,keptRoot,keptModels,cMember,cOffset);assertThat(control.executionGenerationOf("reader_c")).contains(cExecution);
            for(String id:List.of("reader_a","reader_b")) {
                control.stop(id,true);Await.until(id+" to finish its separately confirmed multi-member full preparation",BOUND,() -> {
                    var row=config.getCollection("operator_generations").find(new Document("_id",id)).first();return row!=null && Long.valueOf(2).equals(row.get("stateGeneration"))
                            && "ACTIVE".equals(row.getString("phase")) && control.state(id).filter(PipelineState.STOPPED::equals).isPresent();
                },() -> String.valueOf(config.getCollection("operator_generations").find(new Document("_id",id)).first()));
                // Remove this fixture's old quiet row so an unexecuted new full cannot borrow its value.
                mongo.seed(id.equals("reader_a")?a:b,"quiet",List.of());
                control.lifecycle(id,LifecycleVerb.START);awaitRows(mongo,source,id.equals("reader_a")?a:b,BOUND);
                awaitRows(mongo,source,id.equals("reader_a")?a:b,"quiet",BOUND);
                assertThat(membership(cache,id,"input").get("_id",Document.class)).containsEntry("chain",physical);
                Await.until(id+" to durably confirm the new generation's real quiet snapshot",BOUND,() -> {
                    var count=cache.getCollection("snapshot_counts").find(new Document("_id.scope.pipelineId",id).append("_id.scope.stateGeneration",2L)
                            .append("_id.source",java.util.Base64.getUrlEncoder().withoutPadding().encodeToString("input".getBytes(java.nio.charset.StandardCharsets.UTF_16BE)))
                            .append("_id.table",java.util.Base64.getUrlEncoder().withoutPadding().encodeToString("quiet".getBytes(java.nio.charset.StandardCharsets.UTF_16BE)))).first();
                    var cursor=offset(cache,physical,id,"input");var progress=cursor.get("progress",Document.class);
                    return count!=null && Long.valueOf(1).equals(count.get("rows")) && count.getLong("snapshotEpoch").equals(progress.getLong("snapshotEpoch"))
                            && Long.valueOf(2).equals(cursor.get("stateGeneration")) && progress.getList("snapshotCompletedTables",String.class).contains("quiet");
                },() -> "the new quiet snapshot is not yet durably confirmed");
                mongo.update(second,"items",Map.of("id",3L),Map.of("seq",id.equals("reader_a")?333L:334L));
                awaitRows(mongo,second,c,"items",BOUND);awaitRows(mongo,second,a,"items",BOUND);
                assertThat(config.getCollection("capture_preparations").find(new Document("currentRecovery.operationId",preview.get("operationId"))).first()
                        .get("currentRecovery",Document.class)).isEqualTo(replacement);
                kept(cache,keptChain,keptRoot,keptModels,cMember,cOffset);assertThat(control.executionGenerationOf("reader_c")).contains(cExecution);
            }
            var quietPin=offset(cache,physical,"reader_a","input").get("snapshot",Document.class);assertThat(quietPin).isNotNull();
            var quietModel=quietPin.getList("models",Document.class).stream().filter(value -> "quiet".equals(value.getString("table"))).findFirst().orElseThrow().get("model",Document.class);
            assertThat(cache.getCollection("srs_models").find(new Document("_id",quietModel)).first()).isNotNull();
            mongo.update(source,"orders",Map.of("id",4L),Map.of("seq",404L));awaitRows(mongo,source,a,BOUND);awaitRows(mongo,source,b,BOUND);
            Await.until("the quiet table's exact model to remain in the replacement checkpoint",BOUND,() -> {
                var root=cache.getCollection("srs_chains").find(new Document("_id",physical)).first();
                return root!=null && root.get("checkpoint") instanceof Document checkpoint
                        && checkpoint.getList("tables",Document.class).stream().anyMatch(value -> "quiet".equals(value.getString("table")) && quietModel.equals(value.get("model")));
            },() -> "the replacement checkpoint does not yet reference the quiet model");
            String capture=io.tapstate.core.model.canonical.SourceCaptureIdentity.sharedCapture(canonical);
            String captureOwner=Await.answered("the actual recovered shared capture owner",BOUND,() -> Optional.ofNullable(control.captureOwnersOf("reader_a").get(capture)));
            var priorBoot=cluster.member(captureOwner).clusterMembers().stream().filter(member -> member.nodeId().equals(captureOwner)).findFirst().orElseThrow();
            restartClaimDiagnostic(cache,clusterId,"before-original-owner-restart");
            cluster.restart(captureOwner);
            for(String node:nodes) {
                Await.until(node+" to admit business after the capture owner replacement",BOUND,
                        () -> "READY".equals(cluster.member(node).storageStatus().get("businessPhase")),() -> String.valueOf(cluster.member(node).storageStatus()));
                assertThat(cluster.awaitExactly(node,3,BOUND)).containsExactlyInAnyOrderElementsOf(nodes);
            }
            var nextBoot=cluster.member(captureOwner).clusterMembers().stream().filter(member -> member.nodeId().equals(captureOwner)).findFirst().orElseThrow();
            assertThat(nextBoot.bootId()).isNotEqualTo(priorBoot.bootId());assertThat(nextBoot.memberUuid()).isNotEqualTo(priorBoot.memberUuid());
            restartClaimDiagnostic(cache,clusterId,"after-new-boot-ready");
            var current=cluster.member(requester);mongo.update(source,"orders",Map.of("id",3L),Map.of("seq",303L));
            mongo.update(second,"items",Map.of("id",4L),Map.of("seq",444L));
            try {
                awaitRows(mongo,source,a,BOUND);awaitRows(mongo,source,b,BOUND);awaitRows(mongo,source,a,"quiet",BOUND);awaitRows(mongo,source,b,"quiet",BOUND);
                awaitRows(mongo,second,a,"items",BOUND);awaitRows(mongo,second,c,"items",BOUND);
            } finally {restartClaimDiagnostic(cache,clusterId,"after-original-cdc-wait");}
            assertThat(offset(cache,physical,"reader_a","input").get("snapshot")).isEqualTo(quietPin);
            assertThat(cache.getCollection("srs_models").find(new Document("_id",quietModel)).first()).isNotNull();
            assertThat(offset(cache,keptChain,"reader_c","second").get("snapshot")).isEqualTo(cOffset.get("snapshot"));
            for(String id:List.of("reader_a","reader_b"))assertThat(membership(cache,id,"input").get("_id",Document.class)).containsEntry("chain",physical);
            assertThat(config.getCollection("capture_preparations").find(new Document("currentRecovery.operationId",preview.get("operationId"))).first()
                    .get("currentRecovery",Document.class)).isEqualTo(replacement);
            assertThat(config.getCollection("operator_generations").find(new Document("_id","reader_c")).first()).containsEntry("stateGeneration",1L);
            for(String id:List.of("reader_a","reader_b","reader_c"))Await.until(id+" to continue after the original owner replacement",BOUND,
                    () -> current.state(id).filter(PipelineState.RUNNING::equals).isPresent(),() -> current.failureCode(id).toString());
        }
    }

    @Test @Timeout(180)
    void aRealMongoColumnUsesTheNewModelOnlyAfterAnExplicitClearStateFullLoad() throws Exception {
        Duration columnBound=Duration.ofSeconds(60);String suffix=UUID.randomUUID().toString().replace("-","");
        String cluster="column-"+suffix,cacheDb="column_cache_"+suffix,configUri=CONFIG.getReplicaSetUrl("column_cfg_"+suffix);
        String sourceUri=DATA.getReplicaSetUrl("column_source_"+suffix),targetUri=DATA.getReplicaSetUrl("column_target_"+suffix);
        NativeMongoStorageFixture.prepare(configUri,new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                CACHE.getReplicaSetUrl(cacheDb),cacheDb,null),targetUri,cluster);
        var source=EndpointAddress.uri(sourceUri);var target=EndpointAddress.uri(targetUri);String pipeline="column_reader";
        try(var mongo=new MongoEndpoints();var cacheClient=MongoClients.create(CACHE.getReplicaSetUrl());
                var configClient=MongoClients.create(CONFIG.getReplicaSetUrl());var server=lossServer(configUri,cluster)) {
            mongo.seed(source,"orders",SeedRows.generated(8));var cache=cacheClient.getDatabase(cacheDb);
            var generations=configClient.getDatabase("column_cfg_"+suffix).getCollection("operator_generations");
            var control=new ControlPlane(server.baseUrl());control.login(NativeMongoStorageFixture.USER,NativeMongoStorageFixture.PASSWORD);
            control.registerConnector("mongodb",ConnectorJars.bytesFor("mongodb"));
            control.apply(Map.of("views.tap.yml",control.artifact("views").orElseThrow().canonicalForm(),
                    "input.tap.yml",source("input",sourceUri,"orders"),"column_reader.tap.yml",pipeline(pipeline,List.of("input"),"views",List.of("orders"))));
            control.discoverSchema("input","mongodb",Map.of("isUri",true,"uri",sourceUri));
            control.lifecycle(pipeline,LifecycleVerb.START);awaitRows(mongo,source,target,columnBound);
            String initialAck=Await.answered("the original Mongo snapshot acknowledgement",columnBound,() -> control.durablePosition(pipeline,"orders"));
            mongo.update(source,"orders",Map.of("id",2L),Map.of("seq",202L));awaitRows(mongo,source,target,columnBound);
            Await.answered("the original Mongo CDC acknowledgement",columnBound,() -> control.durablePosition(pipeline,"orders").filter(value -> !value.equals(initialAck)));
            assertThat(pinnedColumns(cache,pipeline,pipeline+"_step",1)).contains("id","seq").doesNotContain("note");
            assertThat(mongo.documents(target,"orders")).allSatisfy(row -> assertThat(row).doesNotContainKey("note"));
            String chain=membership(cache,pipeline,"input").get("_id",Document.class).getString("chain");
            var oldModels=cache.getCollection("srs_models").find(new Document("_id.chain",chain)).into(new ArrayList<>());
            assertThat(oldModels).isNotEmpty();
            control.stop(pipeline,false);Await.until("the old Mongo reader to stop",columnBound,
                    () -> control.state(pipeline).filter(PipelineState.STOPPED::equals).isPresent(),() -> control.failureCode(pipeline).toString());
            for(long id=1;id<=8;id++)mongo.update(source,"orders",Map.of("id",id),Map.of("note","new-full-"+id));
            control.discoverSchema("input","mongodb",Map.of("isUri",true,"uri",sourceUri));
            long began=System.nanoTime();control.stop(pipeline,true);
            Await.until("the explicit new Mongo state generation",columnBound,() -> {
                var row=generations.find(new Document("_id",pipeline)).first();return row!=null && Long.valueOf(2).equals(row.get("stateGeneration"))
                        && "ACTIVE".equals(row.getString("phase")) && control.state(pipeline).filter(PipelineState.STOPPED::equals).isPresent();
            },() -> String.valueOf(generations.find(new Document("_id",pipeline)).first()));
            control.lifecycle(pipeline,LifecycleVerb.START);
            Await.until("the new Mongo model and all full values",columnBound,
                    () -> columnRows(mongo,source).equals(columnRows(mongo,target)) && pinnedColumns(cache,pipeline,pipeline+"_step",2).contains("note"),
                    () -> "target="+columnRows(mongo,target)+", failure="+control.failureCode(pipeline));
            var fullDuration=Duration.ofNanos(System.nanoTime()-began);assertThat(fullDuration).isLessThan(columnBound);
            System.out.println("FORMAL_MONGO_COLUMN_FULL elapsedMs="+fullDuration.toMillis());
            Await.until("the new full's exact snapshot count",columnBound,() -> Long.valueOf(8).equals(control.snapshotRowsRead(pipeline).get("orders")),
                    () -> control.snapshotRowsRead(pipeline).toString());
            var newOffset=offset(cache,chain,pipeline,"input");assertThat(newOffset).containsEntry("stateGeneration",2L);
            var snapshot=newOffset.get("snapshot",Document.class);assertThat(snapshot).isNotNull();
            var modelKey=snapshot.getList("models",Document.class).stream().filter(value -> "orders".equals(value.getString("table")))
                    .findFirst().orElseThrow().get("model",Document.class);
            assertThat(oldModels).as("the new full must publish its own sample after rediscovery")
                    .extracting(old -> old.get("_id")).doesNotContain(modelKey);
            var model = verifiedFullModel(cache, modelKey, snapshot, newOffset);
            String fullAck=Await.answered("the new full's durable acknowledgement",columnBound,() -> control.durablePosition(pipeline,"orders"));
            mongo.update(source,"orders",Map.of("id",3L),Map.of("seq",303L,"note","new-cdc"));
            Await.until("real CDC after the new Mongo full",columnBound,() -> columnRows(mongo,source).equals(columnRows(mongo,target)),
                    () -> "target="+columnRows(mongo,target));
            Await.answered("the new-model CDC acknowledgement",columnBound,() -> control.durablePosition(pipeline,"orders").filter(value -> !value.equals(fullAck)));
            assertFullCheckpoint(cache,chain,columnBound,snapshot,modelKey,model);
            assertPreviousModelsRetainedOrTrimmed(cache,oldModels,modelKey,model);
            assertThat(membership(cache,pipeline,"input")).containsEntry("stateGeneration",2L);
        }
    }

    private static Document verifiedFullModel(MongoDatabase cache, Document modelKey, Document snapshot,
            Document newOffset) {
        var model = cache.getCollection("srs_models").find(new Document("_id", modelKey)).first();
        assertThat(model).isNotNull();
        assertThat(model.get("schema", Document.class).getList("fields", Document.class))
                .extracting(field -> field.getString("name")).contains("id", "seq", "note");
        assertThat(modelKey.get("captureContext", Document.class).getLong("epoch"))
                .isEqualTo(snapshot.getLong("snapshotEpoch"));
        assertThat(newOffset.get("progress", Document.class).getLong("snapshotEpoch"))
                .isEqualTo(snapshot.getLong("snapshotEpoch"));
        return model;
    }

    private static void assertFullCheckpoint(MongoDatabase cache, String chain, Duration columnBound,
            Document snapshot, Document modelKey, Document model) {
        var root=Await.answered("the checkpoint to reference the explicit full's sampled model",columnBound,() -> {
            var current=cache.getCollection("srs_chains").find(new Document("_id",chain)).first();
            if(current==null || current.get("resumeOverride")!=null
                    || !(current.get("checkpoint") instanceof Document sampledCheckpoint)
                    || sampledCheckpoint.getLong("epoch")<snapshot.getLong("snapshotEpoch")) return Optional.empty();
            return sampledCheckpoint.getList("tables",Document.class).stream()
                    .filter(table -> "orders".equals(table.getString("table")) && modelKey.equals(table.get("model"))
                            && table.getLong("sequence")>=model.getLong("ddlSequence"))
                    .findFirst().map(table -> current);
        });
        assertThat(root.get("resumeOverride")).isNull();
        var checkpoint=root.get("checkpoint",Document.class);
        assertThat(checkpoint.getLong("epoch")).isGreaterThanOrEqualTo(snapshot.getLong("snapshotEpoch"));
        var tableCheckpoint=checkpoint.getList("tables",Document.class).stream().filter(value -> "orders".equals(value.getString("table"))).findFirst().orElseThrow();
        assertThat(tableCheckpoint.get("model")).isEqualTo(modelKey);
        assertThat(tableCheckpoint.getLong("sequence")).isGreaterThanOrEqualTo(model.getLong("ddlSequence"));
        assertThat(root).containsEntry("consumerCount",1L);
    }

    private static void assertPreviousModelsRetainedOrTrimmed(MongoDatabase cache, List<Document> oldModels,
            Document modelKey, Document model) {
        for(var old:oldModels) {
            var retained=cache.getCollection("srs_models").find(new Document("_id",old.get("_id"))).first();
            if(retained!=null) {assertThat(retained).isEqualTo(old);continue;}
            var contextId=new Document(old.get("_id",Document.class));contextId.remove("modelVersion");
            var context=cache.getCollection("srs_model_contexts").find(new Document("_id",contextId)).first();assertThat(context).isNotNull();
            var nextId=new Document(modelKey);nextId.remove("modelVersion");
            assertThat(context).containsEntry("nextContext",nextId).containsEntry("nextSequence",model.getLong("ddlSequence"));
            var bounds=cache.getCollection("srs_log_bounds").find(new Document("_id","srs-log-tail:"+old.getString("ringName"))).first();assertThat(bounds).isNotNull();
            assertThat(bounds.getLong("trimmedThrough")).isGreaterThanOrEqualTo(context.getLong("nextSequence")-1);
        }
    }

    private static List<String> pinnedColumns(MongoDatabase cache,String pipeline,String step,long generation) {
        var row=cache.getCollection("derived_schemas").find(new Document("_id",pipeline+'.'+step).append("scope.stateGeneration",generation)).first();
        if(row==null || !(row.get("pin") instanceof Number pin))return List.of();
        return row.getList("versions",Document.class).get(pin.intValue()).getList("columns",Document.class).stream().map(field -> field.getString("name")).toList();
    }
    private static Map<Long,List<Object>> columnRows(MongoEndpoints mongo,EndpointAddress endpoint) {
        var result=new TreeMap<Long,List<Object>>();
        for(var row:mongo.documents(endpoint,"orders"))assertThat(result.put(((Number)row.get("id")).longValue(),
                java.util.Arrays.asList(((Number)row.get("seq")).longValue(),row.get("note")))).isNull();
        return result;
    }

    @Test @Timeout(300)
    void aLostSharedModelRecoversOnlyItsActualReadersWhileAnUnrelatedCaptureKeepsItsValues() throws Exception {
        String suffix=UUID.randomUUID().toString().replace("-","");String cluster="shared-loss-"+suffix;
        String configDb="loss_cfg_"+suffix,cacheDb="loss_cache_"+suffix,sourceDb="loss_source_"+suffix;
        String secondDb="loss_second_"+suffix,configUri=CONFIG.getReplicaSetUrl(configDb);
        String sourceUri=DATA.getReplicaSetUrl(sourceDb),secondUri=DATA.getReplicaSetUrl(secondDb);
        String targetAUri=DATA.getReplicaSetUrl("loss_a_"+suffix),targetBUri=DATA.getReplicaSetUrl("loss_b_"+suffix),targetCUri=DATA.getReplicaSetUrl("loss_c_"+suffix);
        NativeMongoStorageFixture.prepare(configUri,new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                CACHE.getReplicaSetUrl(cacheDb),cacheDb,null),targetAUri,cluster);
        var targetDUri = DATA.getReplicaSetUrl("loss_d_" + suffix);
        var d = EndpointAddress.uri(targetDUri);
        var source=EndpointAddress.uri(sourceUri);var second=EndpointAddress.uri(secondUri);
        var a=EndpointAddress.uri(targetAUri);var b=EndpointAddress.uri(targetBUri);var c=EndpointAddress.uri(targetCUri);
        try(var mongo=new MongoEndpoints();var cacheClient=MongoClients.create(CACHE.getReplicaSetUrl());var configClient=MongoClients.create(CONFIG.getReplicaSetUrl())) {
            mongo.seed(source,"orders",SeedRows.generated(8));mongo.seed(second,"items",SeedRows.generated(5));
            var cache=cacheClient.getDatabase(cacheDb);var config=configClient.getDatabase(configDb);
            var generations=config.getCollection("operator_generations");String canonical,replacement,operation,captureHash;long firstPid;
            // Both boots represent a process replacement on the same node, including its local artifact directory.
            Path staging = Files.createDirectory(work.resolve("shared-loss-staging"));
            try(var server=lossServer(configUri,cluster,staging)) {
                firstPid=server.pid();
                var control=new ControlPlane(server.baseUrl());control.login(NativeMongoStorageFixture.USER,NativeMongoStorageFixture.PASSWORD);
                control.registerConnector("mongodb",ConnectorJars.bytesFor("mongodb"));
                var resources=new LinkedHashMap<String,String>();resources.put("views.tap.yml",control.artifact("views").orElseThrow().canonicalForm());
                resources.put("input.tap.yml",source("input",sourceUri,"orders",true));resources.put("second.tap.yml",source("second",secondUri,"items",true));
                resources.put("target_b.tap.yml",target("target_b",targetBUri));resources.put("target_c.tap.yml",target("target_c",targetCUri));
                resources.put("reader_a.tap.yml",pipeline("reader_a",List.of("input","second"),"views",List.of("orders","items")));
                resources.put("reader_b.tap.yml",pipeline("reader_b",List.of("input"),"target_b",List.of("orders")));
                resources.put("reader_c.tap.yml",pipeline("reader_c",List.of("second"),"target_c",List.of("items")));
                control.apply(resources);
                control.discoverSchema("input","mongodb",sourceSettings(sourceUri,true));
                control.discoverSchema("second","mongodb",sourceSettings(secondUri,true));
                control.lifecycle("reader_c",LifecycleVerb.START);awaitRows(mongo,second,c,"items",BOUND);
                control.lifecycle("reader_a",LifecycleVerb.START);awaitRows(mongo,source,a,BOUND);awaitRows(mongo,second,a,"items",BOUND);
                control.lifecycle("reader_b",LifecycleVerb.START);awaitRows(mongo,source,b,BOUND);
                var first=membership(cache,"reader_b","input");canonical=first.get("_id",Document.class).getString("chain");
                String kept=membership(cache,"reader_c","second").get("_id",Document.class).getString("chain");
                assertThat(kept).isNotEqualTo(canonical);
                var keptRoot=cache.getCollection("srs_chains").find(new Document("_id",kept)).first();
                var keptModels=cache.getCollection("srs_models").find(new Document("_id.chain",kept)).sort(new Document("_id",1)).into(new ArrayList<>());
                long cExecution=Await.answered("C's actual original execution",BOUND,() -> control.executionGenerationOf("reader_c"));
                String cAck=Await.answered("C's original target confirmation",BOUND,() -> control.durablePosition("reader_c","items"));
                var cMember=membership(cache,"reader_c","second");var cOffset=offset(cache,kept,"reader_c","second");
                long bExecution=execution(cache,"reader_b");var bRows=rows(mongo,b);
                for(String id:List.of("reader_a","reader_b")) {
                    control.stop(id,false);Await.until(id+" to stop before shared recovery",BOUND,
                            () -> control.state(id).filter(PipelineState.STOPPED::equals).isPresent(),() -> control.failureCode(id).toString());
                }
                var lost=cache.getCollection("srs_models").find(new Document("_id.chain",canonical)).into(new ArrayList<>());
                assertThat(lost).isNotEmpty();for(var row:lost)assertThat(cache.getCollection("srs_models").deleteOne(new Document("_id",row.get("_id"))).getDeletedCount()).isOne();
                Map<?,?> preview;
                try {preview=explicitSharedPreview(control,canonical);}
                catch(RuntimeException|Error failed) {
                    captureDiagnostic(config,cache,canonical);
                    FailureScene.writeMemberLogs(cluster,Map.of("runtime",server.output()));FailureScene.writeThreads(cluster,server);throw failed;
                }
                verifyAffectedReaders(preview, generations);
                mongo.update(second,"items",Map.of("id",2L),Map.of("seq",222L));awaitRows(mongo,second,c,"items",BOUND);
                Await.answered("C's original target confirmation to advance during the shared preflight",BOUND,
                        () -> control.durablePosition("reader_c","items").filter(value -> !value.equals(cAck)));
                storage(control,"confirm",Map.of("operationId",preview.get("operationId"),"planHash",preview.get("planHash"),
                        "controlRevision",preview.get("controlRevision"),"confirmed",true));
                Await.until("the original shared recovery to publish its exact replacement",BOUND,() -> {
                    var status=storage(control,"status",Map.of("operationId",preview.get("operationId")));
                    if(status.get("executionErrorCode")!=null)throw new AssertionError("shared recovery failed: "+status);
                    return "COMPLETE".equals(status.get("phase"));
                },() -> String.valueOf(storage(control,"status",Map.of("operationId",preview.get("operationId")))));
                operation=(String)preview.get("operationId");
                replacement = verifiedReplacement(config, cache, canonical, operation);
                verifyReadersBeforeClear(control, generations, cache, bExecution, cExecution);
                for(String field:List.of("captureId","captureFence","epoch"))assertThat(cache.getCollection("srs_chains").find(new Document("_id",kept)).first().get(field)).isEqualTo(keptRoot.get(field));
                assertThat(cache.getCollection("srs_models").find(new Document("_id.chain",kept)).sort(new Document("_id",1)).into(new ArrayList<>())).isEqualTo(keptModels);
                var bCheckpoint = stoppedReaderCheckpoint(cache);
                for(String id:List.of("reader_a","reader_b")) {
                    control.stop(id,true);
                    Await.until(id+" to finish its separately confirmed clear",BOUND,() -> {
                        var mapping=generations.find(new Document("_id",id)).first();return mapping!=null && Long.valueOf(2).equals(mapping.get("stateGeneration"))
                                && "ACTIVE".equals(mapping.getString("phase")) && control.state(id).filter(PipelineState.STOPPED::equals).isPresent();
                    },() -> String.valueOf(generations.find(new Document("_id",id)).first()));
                    control.lifecycle(id,LifecycleVerb.START);awaitRows(mongo,source,id.equals("reader_a")?a:b,BOUND);
                    if(id.equals("reader_a")) {
                        awaitRows(mongo,second,a,"items",BOUND);
                        awaitRetainedStoppedReader(control, cache, bCheckpoint, bExecution);
                        mongo.update(source,"orders",Map.of("id",2L),Map.of("seq",202L));awaitRows(mongo,source,a,BOUND);
                        mongo.update(second,"items",Map.of("id",3L),Map.of("seq",333L));awaitRows(mongo,second,c,"items",BOUND);
                        assertThat(rows(mongo,b)).isEqualTo(bRows);assertThat(execution(cache,"reader_b")).isEqualTo(bExecution);
                    }
                    kept(cache,kept,keptRoot,keptModels,cMember,cOffset);
                    assertThat(membership(cache,id,"input")).containsEntry("stateGeneration",2L);
                    assertThat(membership(cache,id,"input").get("_id",Document.class)).containsEntry("chain",replacement);
                }
                resources.put("target_d.tap.yml", target("target_d", targetDUri));
                mongo.update(source, "orders", Map.of("id", 7L), Map.of("seq", 777L));
                awaitRows(mongo, source, b, BOUND);
                awaitRows(mongo, source, a, BOUND);
                // Model a retired first event on this replacement after both readers acknowledged it.
                var ring = io.tapstate.runtime.srs.SrsRingbuffer.ringName(replacement, "orders");
                var bounds = cache.getCollection("srs_log_bounds");
                var head = bounds.find(new Document("_id", "srs-log-bounds:" + ring)).first();
                assertThat(head.getLong("largestSequence")).isNotNegative();
                var key = new Document("_id", "srs-log-tail:" + ring);
                var beforeTrim = bounds.find(key).first();
                assertThat(beforeTrim).isNotNull();
                var trimmed = new Document("trimmedThrough", 0L).append("maxTrimmedEventTime", 1L)
                        .append("trimmedTimeComplete", true);
                assertThat(bounds.updateOne(key, new Document("$set", trimmed)).getMatchedCount()).isOne();
                resources.put("expired.tap.yml", pipeline("expired", List.of("input"), "target_d", List.of("orders"), true)
                        .replace("snapshot_and_cdc", "cdc_only, start_from: '1970-01-01T00:00:00Z'"));
                control.apply(resources);
                control.lifecycle("expired", LifecycleVerb.START);
                Await.until("expired reader to fail", BOUND,
                        () -> control.state("expired").filter(PipelineState.FAILED::equals).isPresent(),
                        () -> control.state("expired").toString());
                assertThat(control.failureCode("expired")).contains(io.tapstate.runtime.srs.CaptureError.SRS_TIME_START_TRIMMED.code());
                assertThat(cache.getCollection("srs_consumers").countDocuments(
                        new Document("pipelineId", "expired").append("detached", false))).isZero();
                assertThat(bounds.replaceOne(new Document(key).append("maxTrimmedEventTime", 1L), beforeTrim)
                        .getMatchedCount()).isOne();
                resources.remove("expired.tap.yml");
                resources.put("reader_d.tap.yml", pipeline("reader_d", List.of("input"), "target_d", List.of("orders"), true));
                control.apply(resources);
                control.lifecycle("reader_d", LifecycleVerb.START);
                Await.until("new reader to join the recovered shared log", BOUND, () -> {
                    if (control.state("reader_d").filter(PipelineState.FAILED::equals).isPresent())
                        throw new AssertionError("new reader failed: " + control.failureCode("reader_d"));
                    return rows(mongo, source).equals(rows(mongo, d));
                }, () -> control.state("reader_d").toString());
                assertThat(membership(cache, "reader_d", "input").get("_id", Document.class)).containsEntry("chain", replacement);
                mongo.update(source,"orders",Map.of("id",4L),Map.of("seq",444L));awaitRows(mongo,source,a,BOUND);awaitRows(mongo,source,b,BOUND);
                awaitRows(mongo,second,a,"items",BOUND);awaitRows(mongo,second,c,"items",BOUND);
                awaitRows(mongo, source, d, BOUND);
                // Delivery can also succeed on a retry after the handoff was abandoned.
                var bindings = generations.find(new Document("_id", "reader_d")).first().get("connectorBindings", Document.class);
                assertThat(bindings).isNotNull();
                assertThat(bindings.getList("effective", Document.class)).extracting(row -> row.getString("purpose"))
                        .containsExactly("SYNC");
                captureHash = verifyReplacementUsage(control, replacement, null);
                control.stop("reader_d", false);
                Await.until("the new reader to stop on the recovered ring", BOUND,
                        () -> control.state("reader_d").filter(PipelineState.STOPPED::equals).isPresent(),
                        () -> control.failureCode("reader_d").toString());
                var originalReader = resources.get("reader_d.tap.yml");
                resources.put("reader_d.tap.yml", originalReader.replace("id: input, srs:", "id: input, as: renamed, srs:"));
                control.apply(resources);
                var refused = control.sourceRequest("POST", "/api/pipelines/reader_d:start", null, null, 500);
                assertThat(((Map<?, ?>) io.tapstate.core.common.JsonReader.parse(refused.body())).get("code"))
                        .isEqualTo(io.tapstate.spi.store.IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN.code());
                assertThat(verifyReplacementUsage(control, replacement, null)).isEqualTo(captureHash);
                resources.put("reader_d.tap.yml", originalReader);
                control.apply(resources);
                control.registerConnector("mongodb", ObservedMongoConnectorJar.build(
                        ConnectorJars.bytesFor("mongodb"), work.resolve("replacement-writes"), "9999.0"));
                mongo.update(source, "orders", Map.of("id", 6L), Map.of("seq", 666L));
                control.lifecycle("reader_d", LifecycleVerb.START);
                Await.until("the new reader to replay from the recovered ring", BOUND, () -> {
                    if (control.state("reader_d").filter(PipelineState.FAILED::equals).isPresent())
                        throw new AssertionError("resuming reader failed: " + control.pipelineStatus("reader_d").get("failure"));
                    return rows(mongo, source).equals(rows(mongo, d));
                }, () -> control.state("reader_d").toString());
                verifyReplacementUsage(control, replacement, captureHash);
                verifyClearedReadersAndUnaffectedCapture(control, generations, cache, replacement, kept, cExecution);
            }
            try(var reopened=lossServer(configUri,cluster,staging)) {
                assertThat(reopened.pid()).isNotEqualTo(firstPid);
                var control=new ControlPlane(reopened.baseUrl());control.login(NativeMongoStorageFixture.USER,NativeMongoStorageFixture.PASSWORD);
                for(String id:List.of("reader_a","reader_b","reader_c"))Await.until(id+" to resume its original new scope after process replacement",BOUND,
                        () -> control.state(id).filter(PipelineState.RUNNING::equals).isPresent(),() -> control.failureCode(id).toString());
                mongo.update(source,"orders",Map.of("id",5L),Map.of("seq",555L));mongo.update(second,"items",Map.of("id",4L),Map.of("seq",444L));
                awaitRows(mongo,source,a,BOUND);awaitRows(mongo,source,b,BOUND);awaitRows(mongo,second,a,"items",BOUND);awaitRows(mongo,second,c,"items",BOUND);
                awaitRows(mongo, source, d, BOUND);
                assertThat(membership(cache, "reader_d", "input").get("_id", Document.class)).containsEntry("chain", replacement);
                verifyReplacementUsage(control, replacement, captureHash);
                verifyDurableRecovery(generations, cache, config, replacement, operation);
            }
        }
    }

    private static void verifyAffectedReaders(Map<?, ?> preview, MongoCollection<Document> generations) {
        assertThat(preview.get("affectedPipelineIds")).isEqualTo(List.of("reader_a", "reader_b"));
        assertThat(preview.get("preflightCurrent")).isEqualTo(true);
        for (String id : List.of("reader_a", "reader_b", "reader_c")) {
            assertThat(generations.find(new Document("_id", id)).first()).containsEntry("stateGeneration", 1L);
        }
    }

    private static String verifiedReplacement(MongoDatabase config, MongoDatabase cache, String canonical, String operation) {
        var bindings = config.getCollection("capture_preparations")
                .find(new Document("currentRecovery.operationId", operation)).into(new ArrayList<>());
        assertThat(bindings).hasSize(1);
        var current = bindings.getFirst().get("currentRecovery", Document.class);
        assertThat(current).containsEntry("phase", "READY").containsEntry("operationId", operation);
        String replacement = current.getString("physicalChain");
        assertThat(replacement).isNotBlank().isNotEqualTo(canonical);
        var retired = cache.getCollection("srs_chains").find(new Document("_id", canonical)).first();
        assertThat(retired.get("recoveryControl", Document.class))
                .containsEntry("phase", "RETIRED").containsEntry("operationId", operation).containsEntry("replacementChain", replacement);
        return replacement;
    }

    private static void verifyReadersBeforeClear(ControlPlane control, MongoCollection<Document> generations,
            MongoDatabase cache, long bExecution, long cExecution) {
        for (String id : List.of("reader_a", "reader_b")) {
            var observed = Await.answered(id + " to publish its state after shared recovery", BOUND,
                    () -> control.state(id));
            assertThat(observed).isEqualTo(PipelineState.STOPPED);
            assertThat(generations.find(new Document("_id", id)).first()).containsEntry("stateGeneration", 1L);
            var refusal = control.startExpectingRefusal(id);
            assertThat(refusal.status()).isEqualTo(409);
            assertThat(refusal.code()).isEqualTo(io.tapstate.spi.store.IoError.PIPELINE_STATE_REBUILD_REQUIRED.code());
        }
        assertThat(execution(cache, "reader_b")).isEqualTo(bExecution);
        assertThat(control.state("reader_c")).contains(PipelineState.RUNNING);
        assertThat(control.executionGenerationOf("reader_c")).contains(cExecution);
    }

    private static Document stoppedReaderCheckpoint(MongoDatabase cache) {
        var checkpoint = cache.getCollection("pipeline_state").find(new Document("_id", "reader_b")).first();
        assertThat(checkpoint).isNotNull();
        assertThat(checkpoint.getString("stateJson")).isEqualTo("STOPPED");
        return checkpoint;
    }

    private static void awaitRetainedStoppedReader(ControlPlane control, MongoDatabase cache, Document bCheckpoint, long bExecution) {
        var bClaim = new Document("resourceType", "PIPELINE_ACTUATION").append("resourceId", "reader_b");
        var claims = cache.getCollection("workload_claims");
        var observations = cache.getCollection("pipeline_observation");
        Await.until("reader_b to remain STOPPED under its current claim", Duration.ofSeconds(10), () -> {
            var claim = claims.find(bClaim).first();
            return claim != null && control.state("reader_b").filter(PipelineState.STOPPED::equals).isPresent()
                    && observations.find(new Document("pipelineId", "reader_b").append("state", "STOPPED")
                            .append("_id.scope", bCheckpoint.get("scope"))
                            .append("_id.epoch", bCheckpoint.getLong("epoch"))
                            .append("_id.claimGeneration", claim.getLong("claimGeneration"))
                            .append("_id.executionGeneration", bExecution)
                            .append("_id.topologyRevision", claim.getLong("topologyRevision"))
                            .append("_id.node", claim.getString("ownerNodeId"))
                            .append("_id.boot", claim.getString("ownerBootId"))).first() != null;
        }, () -> "state=" + control.state("reader_b") + ", claim=" + claims.find(bClaim).first());
        assertThat(cache.getCollection("pipeline_state").find(new Document("_id", "reader_b")).first())
                .containsEntry("scope", bCheckpoint.get("scope")).containsEntry("epoch", bCheckpoint.getLong("epoch"));
    }

    private static void verifyClearedReadersAndUnaffectedCapture(ControlPlane control, MongoCollection<Document> generations,
            MongoDatabase cache, String replacement, String kept, long cExecution) {
        assertThat(generations.find(new Document("_id", "reader_c")).first()).containsEntry("stateGeneration", 1L);
        assertThat(control.executionGenerationOf("reader_c")).contains(cExecution);
        assertThat(membership(cache, "reader_a", "input").get("_id", Document.class)).containsEntry("chain", replacement);
        assertThat(membership(cache, "reader_b", "input").get("_id", Document.class)).containsEntry("chain", replacement);
        assertThat(membership(cache, "reader_a", "second").get("_id", Document.class).getString("chain")).isEqualTo(kept);
    }

    private static void verifyDurableRecovery(MongoCollection<Document> generations, MongoDatabase cache,
            MongoDatabase config, String replacement, String operation) {
        assertThat(generations.find(new Document("_id", "reader_a")).first()).containsEntry("stateGeneration", 2L);
        assertThat(generations.find(new Document("_id", "reader_b")).first()).containsEntry("stateGeneration", 2L);
        assertThat(generations.find(new Document("_id", "reader_c")).first()).containsEntry("stateGeneration", 1L);
        for (String id : List.of("reader_a", "reader_b")) {
            assertThat(membership(cache, id, "input").get("_id", Document.class)).containsEntry("chain", replacement);
        }
        assertThat(config.getCollection("capture_preparations").find(new Document("currentRecovery.operationId", operation)).first()
                .get("currentRecovery", Document.class)).containsEntry("physicalChain", replacement).containsEntry("operationId", operation);
    }

    private RealProcessServer lossServer(String configurationUri,String cluster) {
        return lossServer(configurationUri, cluster, null);
    }
    private RealProcessServer lossServer(String configurationUri,String cluster,Path staging) {
        return RealProcessServer.startPrepared(configurationUri,"127.0.0.1",staging,port -> List.of("--tapstate.cluster.id="+cluster,
                "--tapstate.cluster.node-id=shared-loss-node","--tapstate.hz.member-port=0","--tapstate.hz.jet.cooperative-thread-count=2",
                "--SDK_STATUS_SENDER_ENABLED=false","--logging.level.io.tapstate.app.HazelcastOperatorReadiness=DEBUG",
                "--tapstate.connectors.seed-dir="+work.resolve("no-loss-seeds")));
    }
    private static Map<?,?> storage(ControlPlane control,String action,Map<String,?> request) {
        return (Map<?,?>)io.tapstate.core.common.JsonReader.parse(control.sourceRequest("POST","/api/storage/recovery/"+action,request,null,200).body());
    }
    private static Map<?,?> explicitSharedPreview(ControlPlane control,String canonical) {
        return explicitSharedPreview(control,canonical,Duration.ofSeconds(20));
    }
    private static Map<?,?> explicitSharedPreview(ControlPlane control,String canonical,Duration requestTimeout) {
        var request=Map.<String,Object>of("scope","SHARED_SRS","pipelineIds",List.of(),"canonicalChain",canonical,"physicalChain",canonical);
        var response=control.sourceResponse("POST","/api/storage/recovery/plan",request,null,requestTimeout);
        var result=(Map<?,?>)io.tapstate.core.common.JsonReader.parse(response.body());
        if(response.statusCode()==200) {
            assertThat(result.get("phase")).isEqualTo("PLANNED");return result;
        }
        assertSharedPreflightFence(response.statusCode(), result);
        var operation=control.storageStatus().get("operationId");assertThat(operation).isInstanceOf(String.class);
        var original=storage(control,"status",Map.of("operationId",operation));
        assertThat(original.get("phase")).isEqualTo("PLANNED");assertThat(original.get("preflightCurrent")).isEqualTo(false);
        assertThat(original.get("canonicalChain")).isEqualTo(canonical);assertThat(original.get("physicalChain")).isEqualTo(canonical);
        // A separate explicit preflight uses the saved operation; it neither confirms nor replaces it.
        var recheck=new LinkedHashMap<>(request);recheck.put("operationId",operation);
        var refreshed=Await.answered("the original shared recovery preflight " + operation, BOUND, () -> {
            var pending = storage(control, "status", Map.of("operationId", operation));
            assertThat(pending.get("phase")).isEqualTo("PLANNED");
            assertThat(pending.get("canonicalChain")).isEqualTo(canonical);
            assertThat(pending.get("physicalChain")).isEqualTo(canonical);
            var retry = control.sourceResponse("POST", "/api/storage/recovery/plan", recheck, null,requestTimeout);
            var body = (Map<?, ?>) io.tapstate.core.common.JsonReader.parse(retry.body());
            if (retry.statusCode() == 200) return Optional.of(body);
            assertSharedPreflightFence(retry.statusCode(), body);
            return Optional.empty();
        });
        assertThat(refreshed.get("phase")).isEqualTo("PLANNED");
        assertThat(refreshed.get("operationId")).isEqualTo(operation);
        assertThat(((Number)refreshed.get("controlRevision")).longValue()).isGreaterThan(((Number)original.get("controlRevision")).longValue());
        assertThat(refreshed.get("planHash")).isNotEqualTo(original.get("planHash"));
        return refreshed;
    }

    private static void assertSharedPreflightFence(int status, Map<?, ?> response) {
        assertThat(status).as("shared recovery preflight: %s", response).isEqualTo(500);
        assertThat(response.get("code")).as("shared recovery preflight: %s", response).isEqualTo("TS0360034");
    }
    private static void restartClaimDiagnostic(MongoDatabase cache,String cluster,String phase) {
        var fields=new Document("_id",0);
        for(String field:List.of("clusterId","resourceType","resourceId","ownerNodeId","ownerBootId","claimGeneration","executionGeneration","topologyRevision","leaseUntil"))fields.append(field,1);
        fields.append("serverNow","$$NOW").append("remainingMillis",new Document("$subtract",List.of("$leaseUntil","$$NOW")))
                .append("observedLeased",new Document("$gt",List.of("$leaseUntil","$$NOW")));
        var rows=cache.getCollection("workload_claims").aggregate(List.of(new Document("$match",new Document("clusterId",cluster)
                .append("resourceType",new Document("$in",List.of("CAPTURE","PIPELINE_ACTUATION")))),new Document("$project",fields))).into(new ArrayList<>());
        System.err.println("SHARED_RESTART_CLAIMS "+new Document("phase",phase).append("claims",rows).toJson());
    }
    private static void captureDiagnostic(MongoDatabase config,MongoDatabase cache,String canonical) {
        var root=config.getCollection("storage_recovery").find(new Document("_id","cluster")).first();
        var pending=root==null?null:root.get("pendingRecovery",Document.class);
        var snapshot=pending==null?null:pending.get("sharedSrs",Document.class);
        var expected=snapshot==null?null:snapshot.get("captureFence",Document.class);
        String capture=io.tapstate.core.model.canonical.SourceCaptureIdentity.sharedCapture(canonical);
        var projection=new Document("_id",0).append("leaseUntil",1).append("observedLeased",1);
        var fixed=new Document();
        for(String field:List.of("clusterId","resourceType","resourceId","ownerNodeId","ownerBootId",
                "claimGeneration","executionGeneration","topologyRevision")) {
            projection.append(field,1);if(expected!=null)fixed.append(field,expected.get(field));
        }
        var actual=cache.getCollection("workload_claims").aggregate(List.of(
                new Document("$match",new Document("resourceType","CAPTURE").append("resourceId",capture)),
                new Document("$set",new Document("observedLeased",new Document("$gt",List.of("$leaseUntil","$$NOW")))),
                new Document("$project",projection))).first();
        System.err.println("SHARED_RECOVERY_CAPTURE_DIAGNOSTIC "+new Document("expectedFence",fixed).append("actualClaim",actual).toJson());
    }
    private static Document membership(MongoDatabase cache,String pipeline,String source) {
        var members=cache.getCollection("srs_consumers").find(new Document("pipelineId",pipeline).append("sourceId",source).append("detached",false)).into(new ArrayList<>());
        assertThat(members).hasSize(1);return members.getFirst();
    }
    private static Document offset(MongoDatabase cache,String chain,String pipeline,String source) {
        var row=cache.getCollection("srs_consumer_offsets").find(new Document("_id.chain",chain)
                .append("_id.consumer",io.tapstate.spi.store.SrsConsumerId.of(pipeline,source).value())).first();
        assertThat(row).isNotNull();return row;
    }
    private static long execution(MongoDatabase cache,String pipeline) {
        var row=cache.getCollection("workload_claims").find(new Document("resourceType","PIPELINE_ACTUATION").append("resourceId",pipeline)).first();
        assertThat(row).isNotNull();return row.getLong("executionGeneration");
    }
    private static void kept(MongoDatabase cache,String chain,Document root,List<Document> models,Document member,Document cursor) {
        var actualRoot=cache.getCollection("srs_chains").find(new Document("_id",chain)).first();assertThat(actualRoot).isNotNull();
        for(String field:List.of("captureId","captureFence","epoch"))assertThat(actualRoot.get(field)).as("unaffected capture %s",field).isEqualTo(root.get(field));
        assertThat(actualRoot.getLong("checkpointRevision")).isGreaterThanOrEqualTo(root.getLong("checkpointRevision"));
        assertThat(cache.getCollection("srs_models").find(new Document("_id.chain",chain)).sort(new Document("_id",1)).into(new ArrayList<>())).isEqualTo(models);
        var actual=membership(cache,"reader_c","second");
        for(String field:List.of("_id","pipelineId","sourceId","stateGeneration","commandFence"))assertThat(actual.get(field)).as("unaffected C %s",field).isEqualTo(member.get(field));
        var next=offset(cache,chain,"reader_c","second");assertThat(next.get("snapshot")).isEqualTo(cursor.get("snapshot"));
        assertThat(next.getLong("progressRevision")).isGreaterThanOrEqualTo(cursor.getLong("progressRevision"));
        var before=cursor.get("progress",Document.class);var after=next.get("progress",Document.class);
        for(String field:List.of("snapshotEpoch","cdcStartPosition"))assertThat(after.get(field)).isEqualTo(before.get(field));
        assertThat(after.getList("snapshotCompletedTables",String.class)).containsAll(before.getList("snapshotCompletedTables",String.class));
        for(var old:before.getList("perTableSeq",Document.class)) {
            var now=after.getList("perTableSeq",Document.class).stream().filter(value -> value.getString("table").equals(old.getString("table"))).findFirst().orElseThrow();
            assertThat(now.getLong("sequence")).isGreaterThanOrEqualTo(old.getLong("sequence"));
        }
        if(before.get("sinkAcked") instanceof Document ack) {
            var nextAck=after.get("sinkAcked",Document.class);assertThat(nextAck).isNotNull();
            assertThat(new io.tapstate.core.event.SourceOrder(nextAck.getLong("epoch"),nextAck.getLong("sequence")))
                    .isGreaterThanOrEqualTo(new io.tapstate.core.event.SourceOrder(ack.getLong("epoch"),ack.getLong("sequence")));
        }
    }
    private static String source(String id, String uri, String table) {
        return source(id, uri, table, false);
    }

    private static String source(String id, String uri, String table, boolean preImage) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { isUri: true, uri: "%s"%s }
                mode: cdc
                tables: [ %s ]
                """.formatted(id, uri, preImage ? ", preImage: true" : "", table);
    }

    private static Map<String, Object> sourceSettings(String uri, boolean preImage) {
        return preImage ? Map.of("isUri", true, "uri", uri, "preImage", true)
                : Map.of("isUri", true, "uri", uri);
    }

    private static String verifyReplacementUsage(ControlPlane control, String replacement, String priorHash) {
        var versions = (List<?>) control.pipelineStatus("reader_d").get("connectorVersions");
        var source = (Map<?, ?>) versions.stream().filter(row -> "CAPTURE".equals(((Map<?, ?>) row).get("purpose")))
                .findFirst().orElseThrow(() -> new AssertionError("Missing capture version: " + versions));
        assertThat(source.get("nodeId")).isEqualTo("input");
        String hash = (String) source.get("sha256");
        assertThat(source.get("chainId")).isEqualTo(replacement);
        if (priorHash != null) {
            assertThat(hash).isEqualTo(priorHash);
            assertThat(versions).anyMatch(row -> "SYNC".equals(((Map<?, ?>) row).get("purpose"))
                    && !hash.equals(((Map<?, ?>) row).get("sha256")));
        }
        var result = (Map<?, ?>) io.tapstate.core.common.JsonReader.parse(control.sourceRequest("GET",
                "/api/connector-center/mongodb/versions/" + hash + "/usages?search=reader_d", null, null, 200).body());
        var reader = (Map<?, ?>) ((List<?>) result.get("pipelines")).getFirst();
        assertThat(reader.get("pipelineId")).isEqualTo("reader_d");
        assertThat(((List<?>) reader.get("connectors")).contains(source)).isTrue();
        return hash;
    }

    private static String target(String id,String uri) {
        return "version: tapstate/v1\nkind: source\nid: "+id+"\nconnector: mongodb\nconfig: { isUri: true, uri: \""+uri+"\" }\n";
    }
    private static String pipeline(String id,List<String> sources,String target,List<String> tables) {
        return pipeline(id,sources,target,tables,false);
    }

    private static String pipeline(String id,List<String> sources,String target,List<String> tables,boolean preImage) {
        String node = preImage ? ", nodeConfig: { preImage: true }" : "";
        String references=sources.stream().map(source -> "{ id: "+source+", srs: true"+node+" }").collect(java.util.stream.Collectors.joining(", "));
        return "version: tapstate/v1\nkind: pipeline\nid: "+id+"\nsource: [ "+references+" ]\nsettings: { read_mode: snapshot_and_cdc }\n"
                +"transforms:\n  - { id: "+id+"_step, from: [ "+String.join(", ",tables)+" ], type: filter, expr: \"op != 'x'\" }\n"
                +"serve:\n  from: "+id+"_step\n  sync:\n    - source: "+target+"\n      on_full_load: clear\n";
    }

    @Test @Timeout(300)
    void oneExplicitFullKeepsTheOtherConsumersLiveCdcModelsAndOriginalGeneration() throws Exception {
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String cluster = "shared-" + suffix, cacheDb = "shared_cache_" + suffix, sourceDb = "shared_source_" + suffix;
        String configDb = "shared_cfg_" + suffix, configUri = CONFIG.getReplicaSetUrl(configDb);
        String sourceUri = DATA.getReplicaSetUrl(sourceDb), targetAUri = DATA.getReplicaSetUrl("shared_a_" + suffix),
                targetBUri = DATA.getReplicaSetUrl("shared_b_" + suffix), appName = "shared-source-" + suffix;
        String taggedSource = sourceUri + (sourceUri.contains("?") ? "&" : "?") + "appName=" + appName;
        NativeMongoStorageFixture.prepare(configUri, new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                CACHE.getReplicaSetUrl(cacheDb), cacheDb, null), targetAUri, cluster);
        var source = EndpointAddress.uri(sourceUri); var targetA = EndpointAddress.uri(targetAUri); var targetB = EndpointAddress.uri(targetBUri);
        try (var mongo = new MongoEndpoints(); var dataClient = MongoClients.create(DATA.getReplicaSetUrl());
             var cacheClient = MongoClients.create(CACHE.getReplicaSetUrl()); var configClient = MongoClients.create(CONFIG.getReplicaSetUrl())) {
            mongo.seed(source, "orders", SeedRows.generated(8));
            try (var server = RealProcessServer.startPrepared(configUri, "127.0.0.1", port -> List.of(
                    "--tapstate.cluster.id=" + cluster, "--tapstate.cluster.node-id=shared-node", "--tapstate.hz.member-port=0",
                    "--tapstate.hz.jet.cooperative-thread-count=2", "--SDK_STATUS_SENDER_ENABLED=false",
                    "--tapstate.connectors.seed-dir=" + work.resolve("no-seeds")))) {
                var control = new ControlPlane(server.baseUrl()); control.login(NativeMongoStorageFixture.USER, NativeMongoStorageFixture.PASSWORD);
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                var resources = new LinkedHashMap<String, String>();
                resources.put("views.tap.yml", control.artifact("views").orElseThrow().canonicalForm());
                resources.put("input.tap.yml", """
                        version: tapstate/v1
                        kind: source
                        id: input
                        connector: mongodb
                        config: { isUri: true, uri: "%s", preImage: true }
                        mode: cdc
                        tables: [ orders ]
                        """.formatted(taggedSource));
                resources.put("target_b.tap.yml", """
                        version: tapstate/v1
                        kind: source
                        id: target_b
                        connector: mongodb
                        config: { isUri: true, uri: "%s" }
                        """.formatted(targetBUri));
                resources.put("reader_a.tap.yml", pipeline("reader_a", "views"));
                resources.put("reader_b.tap.yml", pipeline("reader_b", "target_b"));
                control.apply(resources); control.discoverSchema("input", "mongodb", sourceSettings(taggedSource, true));
                control.lifecycle("reader_a", LifecycleVerb.START); awaitRows(mongo, source, targetA, BOUND);
                control.lifecycle("reader_b", LifecycleVerb.START); awaitRows(mongo, source, targetB, BOUND);
                String beforeAck = Await.answered("the second consumer's initial target confirmation", BOUND,
                        () -> control.durablePosition("reader_b", "orders"));
                long beforeExecution = Await.answered("the second consumer's original execution", BOUND,
                        () -> control.executionGenerationOf("reader_b"));
                var cache = cacheClient.getDatabase(cacheDb); var generations = configClient.getDatabase(configDb).getCollection("operator_generations");
                var chains = cache.getCollection("srs_chains"); assertThat(chains.countDocuments()).isOne();
                var originalChain = chains.find().first();
                assertConsumer(cache, "reader_b", 1, originalChain.get("_id"));
                var models = cache.getCollection("srs_models").find().sort(new Document("_id", 1)).into(new ArrayList<>());
                assertThat(models).isNotEmpty();
                control.stop("reader_a", true);
                // Runtime reads remain fenced while CONFIG is publishing the replacement scope.
                Await.until("only the first consumer's explicit full replacement to complete", BOUND,
                        () -> {
                            var mapping = generations.find(new Document("_id", "reader_a")).first();
                            return mapping != null && Long.valueOf(2).equals(mapping.get("stateGeneration"))
                                    && "ACTIVE".equals(mapping.getString("phase"))
                                    && control.state("reader_a").filter(PipelineState.STOPPED::equals).isPresent();
                        }, () -> "mapping=" + generations.find(new Document("_id", "reader_a")).first());
                MongoDatabase admin = dataClient.getDatabase("admin");
                long entered = ((Number) admin.runCommand(new Document("configureFailPoint", "failCommand")
                        .append("mode", new Document("times", 1)).append("data", new Document("failCommands", List.of("find"))
                                .append("namespace", sourceDb + ".orders").append("appName", appName)
                                .append("blockConnection", true).append("blockTimeMS", 30000))).get("count")).longValue();
                var fullCount = new Document("_id.scope.pipelineId", "reader_a").append("_id.scope.stateGeneration", 2L);
                try (var starter = Executors.newSingleThreadExecutor()) {
                    var start = starter.submit(() -> control.lifecycle("reader_a", LifecycleVerb.START));
                    try {
                        admin.runCommand(new Document("waitForFailPoint", "failCommand").append("timesEntered", entered + 1).append("maxTimeMS", 15000));
                        Object held = Await.answered("the first consumer's real source read to be held", Duration.ofSeconds(5),
                                () -> heldRead(admin, appName, sourceDb)).get("opid");
                        assertThat(cache.getCollection("snapshot_counts").countDocuments(fullCount)).isZero();
                        mongo.update(source, "orders", Map.of("id", 2L), Map.of("seq", 222L));
                        awaitRows(mongo, source, targetB, Duration.ofSeconds(8));
                        // The sink can batch durable acknowledgements for ten seconds before observation catches up.
                        Await.answered("the unaffected consumer's target confirmation during the held full start", Duration.ofSeconds(20),
                                () -> control.durablePosition("reader_b", "orders").filter(value -> !value.equals(beforeAck)));
                        assertThat(heldRead(admin, appName, sourceDb).map(op -> op.get("opid"))).contains(held);
                        assertThat(cache.getCollection("snapshot_counts").countDocuments(fullCount)).isZero();
                        assertConsumer(cache, "reader_b", 1, originalChain.get("_id"));
                        assertThat(control.state("reader_b")).contains(PipelineState.RUNNING);
                    } finally { admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off")); }
                    start.get(60, TimeUnit.SECONDS);
                }
                awaitRows(mongo, source, targetA, BOUND);
                Await.until("the replacement generation's actual full read to finish", BOUND,
                        () -> cache.getCollection("snapshot_counts").countDocuments(new Document(fullCount).append("rows", 8L)) == 1,
                        () -> "snapshot counts=" + cache.getCollection("snapshot_counts").find(fullCount).into(new ArrayList<>()));
                mongo.update(source, "orders", Map.of("id", 4L), Map.of("seq", 444L));
                awaitRows(mongo, source, targetA, BOUND); awaitRows(mongo, source, targetB, BOUND);
                assertThat(generations.find(new Document("_id", "reader_b")).first()).containsEntry("stateGeneration", 1L);
                assertThat(control.executionGenerationOf("reader_b")).contains(beforeExecution);
                assertConsumer(cache, "reader_a", 2, originalChain.get("_id"));
                assertConsumer(cache, "reader_b", 1, originalChain.get("_id"));
                assertThat(chains.countDocuments()).isOne();
                assertThat(chains.find().first()).containsEntry("_id", originalChain.get("_id")).containsEntry("epoch", originalChain.get("epoch"));
                assertThat(cache.getCollection("srs_models").find().sort(new Document("_id", 1)).into(new ArrayList<>())).isEqualTo(models);
                assertThat(control.state("reader_a")).contains(PipelineState.RUNNING);
                assertThat(control.state("reader_b")).contains(PipelineState.RUNNING);
            }
        }
    }

    private static Optional<Document> heldRead(MongoDatabase admin, String appName, String database) {
        return admin.runCommand(new Document("currentOp", 1).append("$all", true)).getList("inprog", Document.class).stream()
                .filter(op -> appName.equals(op.getString("appName")))
                .filter(op -> op.get("command") instanceof Document command && "orders".equals(command.getString("find"))
                        && database.equals(command.getString("$db"))).findFirst();
    }

    private static void assertConsumer(MongoDatabase cache, String pipeline, long generation, Object chain) {
        var consumers = cache.getCollection("srs_consumers").find(new Document("pipelineId", pipeline)
                .append("stateGeneration", generation).append("detached", false)).into(new ArrayList<>());
        assertThat(consumers).hasSize(1);
        assertThat(consumers.getFirst().get("_id", Document.class)).containsEntry("chain", chain);
    }

    private static void awaitRows(MongoEndpoints mongo, EndpointAddress source, EndpointAddress target, Duration bound) {
        awaitRows(mongo,source,target,"orders",bound);
    }
    private static void awaitRows(MongoEndpoints mongo,EndpointAddress source,EndpointAddress target,String table,Duration bound) {
        Await.until("all actual target values to match the source",bound,() -> rows(mongo,source,table).equals(rows(mongo,target,table)),
                () -> "target="+rows(mongo,target,table));
    }
    private static Map<Long, Long> rows(MongoEndpoints mongo, EndpointAddress endpoint) {
        return rows(mongo,endpoint,"orders");
    }
    private static Map<Long, Long> rows(MongoEndpoints mongo, EndpointAddress endpoint,String table) {
        var result = new TreeMap<Long, Long>();
        for (var row : mongo.documents(endpoint, table))
            assertThat(result.put(((Number) row.get("id")).longValue(), ((Number) row.get("seq")).longValue())).isNull();
        return result;
    }
    private static String pipeline(String id, String target) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: [ { id: input, srs: true, nodeConfig: { preImage: true } } ]
                settings: { read_mode: snapshot_and_cdc }
                serve:
                  from: orders
                  sync:
                    - source: %s
                      on_full_load: clear
                """.formatted(id, target);
    }
    private static MongoDBContainer mongo() {
        return new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
                .withCreateContainerCmdModifier(command -> command.getHostConfig().withMemory(768L * 1024 * 1024).withNanoCPUs(1_000_000_000L));
    }

    private static void startDuringOriginPublication(PartitionableCluster cluster, List<String> nodes,
            ControlPlane control, MongoDatabase config, boolean atDeadline) throws Exception {
        var pending = new Document("ownerKind", "CHAIN").append("generation", 1L).append("originGeneration", 0L);
        var scopes = config.getCollection("pdk_note_scopes");
        assertThat(scopes.countDocuments(pending)).isZero();
        var debuggers = new ArrayList<VirtualMachine>();
        try {
            for (var node : nodes) {
                var debugger = cluster.process(node).attachDebugger();
                debuggers.add(debugger);
                var store = debugger.classesByName("io.tapstate.adapters.mongostore.MongoRequiredNoteStore").getFirst();
                for (var method : List.of("prepareSharedOrigin", "prepareOrigin")) {
                    var request = debugger.eventRequestManager().createBreakpointRequest(store.methodsByName(method).getFirst().location());
                    request.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
                    request.enable();
                }
            }
            control.lifecycle("reader_b", LifecycleVerb.START);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (System.nanoTime() < deadline) {
                for (var debugger : debuggers) {
                    EventSet events = debugger.eventQueue().remove(50);
                    if (events == null) continue;
                    for (var event : events) {
                        if (!(event instanceof BreakpointEvent hit)) continue;
                        var token = (ObjectReference) hit.thread().frame(0).getArgumentValues().getFirst();
                        var owner = objectField(token, "owner");
                        var namespace = ((StringReference) objectField(owner, "namespace")).value();
                        var selector = new Document(pending).append("_id.namespace", namespace);
                        if (scopes.find(selector).first() == null) continue;
                        debuggers.forEach(vm -> vm.eventRequestManager().breakpointRequests().forEach(EventRequest::disable));
                        String publisher = nodes.get(debuggers.indexOf(debugger));
                        System.out.println("probe: held the origin publisher on " + publisher + " at " + namespace);
                        String peer = nodes.stream().filter(node -> !node.equals(publisher)).findFirst().orElseThrow();
                        var reader = cluster.member(peer);
                        startReaderWhileOriginIsPending(debuggers, debugger, events, reader, scopes, selector, atDeadline);
                        Await.until("reader_a to start after the matching origin publishes", BOUND, () -> {
                            assertThat(reader.failureCode("reader_a")).as("reader_a startup failure").isEmpty();
                            return reader.state("reader_a").filter(PipelineState.RUNNING::equals).isPresent();
                        }, () -> reader.state("reader_a").toString());
                        return;
                    }
                    events.resume();
                }
            }
            throw new AssertionError("The fixture did not observe a reserved input origin about to be published");
        } finally {
            debuggers.forEach(VirtualMachine::dispose);
        }
    }

    private static void startReaderWhileOriginIsPending(List<VirtualMachine> debuggers, VirtualMachine publisher,
            EventSet publication, ControlPlane peer, MongoCollection<Document> scopes, Document pendingOrigin,
            boolean atDeadline) throws Exception {
        String namespace = pendingOrigin.getString("_id.namespace");
        var local = breakpoint(publisher, "PipelineFirstStatePreparer", "prepareDeferred");
        var remote = debuggers.stream().filter(vm -> vm != publisher)
                .map(vm -> breakpoint(vm, "PipelineConnectorExecutions", "waitForPlanningOrigin")).toList();
        var contenders = new ArrayList<EventSet>();
        try {
            peer.lifecycle("reader_a", LifecycleVerb.START);
            long setupDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(atDeadline ? 15 : 10);
            long firstWait = 0;
            VirtualMachine reader = null;
            while (System.nanoTime() < setupDeadline) {
                for (var vm : debuggers) {
                    var events = vm.eventQueue().remove(50);
                    if (events == null) continue;
                    try {
                        for (var event : events) {
                            if (!(event instanceof BreakpointEvent hit)
                                    || (!hit.request().equals(local) && !remote.contains(hit.request()))) continue;
                            var frame = hit.thread().frame(0);
                            var argument = (ObjectReference) frame.getArgumentValues().getFirst();
                            var intent = vm == publisher ? objectField(argument, "intent") : argument;
                            var pipeline = (StringReference) objectField(objectField(intent, "scope"), "pipelineId");
                            if (!"reader_a".equals(pipeline.value())) continue;
                            if (hit.request().equals(local)) {
                                contenders.add(events);
                                break;
                            }
                            var pending = (ObjectReference) frame.getArgumentValues().get(1);
                            var owner = objectField(objectField(pending, "token"), "owner");
                            var origin = (StringReference) objectField(owner, "namespace");
                            if (!namespace.equals(origin.value())) continue;
                            long observed = System.nanoTime();
                            if (reader == null) {
                                reader = vm;
                                firstWait = observed;
                            } else if (vm == reader) {
                                var executions = frame.thisObject();
                                long budget = ((LongValue) executions.getValue(
                                        executions.referenceType().fieldByName("captureWaitNanos"))).value();
                                assertThat(peer.failureCode("reader_a")).as("reader_a failure while waiting for %s", namespace).isEmpty();
                                assertThat(scopes.find(pendingOrigin).first()).as("pending origin %s", namespace).isNotNull();
                                System.out.println("probe: reader_a retried planning while " + namespace + " was pending");
                                remote.forEach(EventRequest::disable);
                                publication.resume();
                                var published = new Document(pendingOrigin).append("originGeneration", 1L);
                                Await.until("the held publisher to commit the matching origin", Duration.ofSeconds(10),
                                        () -> scopes.find(published).first() != null, published::toJson);
                                if (atDeadline) {
                                    // Wait registration happened between the first breakpoint and this retry.
                                    assertThat(System.nanoTime() - firstWait).as("elapsed at publication").isLessThan(budget);
                                    Await.until("the reader's original wait to expire", Duration.ofNanos(budget).plusSeconds(2),
                                            () -> System.nanoTime() - observed >= budget, () -> "reader_a still held");
                                }
                                return;
                            }
                        }
                    } finally {
                        if (!contenders.contains(events)) events.resume();
                    }
                }
                assertThat(peer.failureCode("reader_a")).as("reader_a failure while waiting for %s", namespace).isEmpty();
            }
            throw new AssertionError("The fixture did not observe reader_a retry planning while " + namespace + " was pending");
        } finally {
            local.disable();
            remote.forEach(EventRequest::disable);
            contenders.forEach(EventSet::resume);
        }
    }

    private static EventRequest breakpoint(VirtualMachine debugger, String type, String method) {
        var location = debugger.classesByName("io.tapstate.app." + type).getFirst().methodsByName(method).getFirst().location();
        var request = debugger.eventRequestManager().createBreakpointRequest(location);
        request.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
        request.enable();
        return request;
    }

    private static ObjectReference objectField(ObjectReference object, String field) {
        return (ObjectReference) object.getValue(object.referenceType().fieldByName(field));
    }
}
