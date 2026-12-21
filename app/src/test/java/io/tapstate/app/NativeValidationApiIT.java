package io.tapstate.app;

import com.mongodb.client.MongoClients;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.TokenService;
import io.tapstate.core.model.*;
import io.tapstate.core.validation.ValidationError;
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

/** Authenticated native HTTP through the real registered connector, independent metadata and CONFIG store. */
@RequiresDocker
class NativeValidationApiIT {
    @Container static final MongoDBContainer MONGO=NativeValidationOwnerReservationsIT.MONGO;
    @TempDir Path work;
    @Test @Timeout(120) void fullMethodsAndObservedDifferencesUseTheActiveChildAndRealRegisteredPdk()throws Exception{
        verify(false, false);
    }

    @Test @Timeout(90) void uriOnlyCountUsesTheRegisteredPdkWithoutAnArtifactCapabilityOverride() throws Exception {
        verify(true, false);
    }

    @Test @Timeout(120) void operatorPreflightTracksIndexChangesWithoutReadingBusinessRows() throws Exception {
        verify(false, true);
    }

    private void verifyOperatorGate(ArtifactStore artifacts,RestClient http,String write,
            org.springframework.context.ConfigurableApplicationContext child){
        var from=FromClause.list(FromRef.literal("validation_input.orders"));
        var step=Step.inline("filtered",from,new TransformBody.Filter("after.id > 0"),null);
        var flow=new PipelineResource("validation_operator_flow",null,List.of(SourceRef.spec("validation_input",false)),List.of(step),null,
                new ServeBlock.Inline("serve",FromRef.literal("filtered"),
                        List.of(new SyncElement("out","validation_target",null,new RenameSpec(null,null,"checked_",null),null)),null,null),null,null);
        artifacts.create(flow);
        var tasks=child.getBean(io.tapstate.control.core.ValidationConfigurationService.class);
        var before=child.getBean(com.hazelcast.core.HazelcastInstance.class).getJet().getJobs().size();
        for(var method:List.of("COUNT","UNIQUE_KEY","FULL_COLUMN")){
            var task="operator_"+method.toLowerCase(Locale.ROOT);
            var keys=method.equals("COUNT")?Map.of():Map.of("orders",Map.of("id",UUID.randomUUID().toString(),
                    "fields",List.of(Map.of("source","id","target","id"))));
            var input=Map.of("pipelineId",flow.id(),"taskId",task,"expectedRevision","0","method",method,
                    "mappings",List.of(Map.of("mappingId","orders","outputId","out","sourceId","validation_input","table","orders")),
                    "confirmations",keys);
            var evaluated=http.post().uri("/api/validation:evaluate").header("Authorization","Bearer "+write)
                    .contentType(MediaType.APPLICATION_JSON).body(input).retrieve().body(Map.class);
            assertThat(evaluated).containsEntry("method",method).containsEntry("fingerprint",null)
                    .containsEntry("comparisonFingerprint",null);
            var mapping=(Map<?,?>)((List<?>)evaluated.get("mappings")).getFirst();
            assertThat(mapping.get("readiness")).isEqualTo("WRITE_DISABLED");
            var disabled = Map.of("code", "TS0300028", "params", Map.of("pipeline", flow.id()));
            assertThat(((List<?>) mapping.get("findings")).contains(disabled)).isTrue();
            var bypass=Map.of("input",input,"fingerprint","a".repeat(64),"commandId",UUID.randomUUID().toString(),
                    "historyLimit",10,"scheduleEnabled",true,
                    "schedule",Map.of("kind","CRON","expression","* * * * *","zoneId","UTC"));
            var denied=http.post().uri("/api/validation:save").header("Authorization","Bearer "+write)
                    .contentType(MediaType.APPLICATION_JSON).body(bypass).exchange((request,response)->new AbstractMap.SimpleImmutableEntry<>(
                            response.getStatusCode().value(),response.bodyTo(Map.class)));
            assertThat(denied.getKey()).isEqualTo(409);
            assertThat(denied.getValue()).containsEntry("outcome","PRECHECK_REQUIRED");
            assertThat(denied.getValue().get("finding")).isEqualTo(disabled);
            assertThat(tasks.read(flow.id(),task)).isEmpty();
        }
        var missing = new PipelineResource("missing_target_flow",null,List.of(SourceRef.spec("validation_input",false)),
                List.of(step),null,new ServeBlock.Inline("serve",FromRef.literal("filtered"),List.of(
                new SyncElement("out","validation_target",null,new RenameSpec(null,null,"missing_",null),null)),null,null),null,null);
        artifacts.create(missing);
        var draft = Map.of("pipelineId",missing.id(),"taskId","missing_target","expectedRevision","0","method","COUNT",
                "mappings",List.of(Map.of("mappingId","orders","outputId","out","sourceId","validation_input","table","orders")),
                "confirmations",Map.of());
        var evaluated = http.post().uri("/api/validation:evaluate").header("Authorization","Bearer "+write)
                .contentType(MediaType.APPLICATION_JSON).body(draft).retrieve().body(Map.class);
        var unavailable = (Map<?,?>)((List<?>)evaluated.get("mappings")).getFirst();
        assertThat(unavailable.get("readiness")).isEqualTo("UNAVAILABLE");
        var reason = Map.of("code",ValidationError.FULL_TABLE_MISSING.code(),
                "params",Map.of("node","validation_target","table","missing_orders"));
        assertThat((List<Map>)unavailable.get("findings")).contains(reason);
        var rejected = http.post().uri("/api/validation:save").header("Authorization","Bearer "+write)
                .contentType(MediaType.APPLICATION_JSON).body(Map.of("input",draft,"fingerprint","a".repeat(64),
                        "commandId",UUID.randomUUID().toString(),"historyLimit",10,"scheduleEnabled",false))
                .exchange((request,response)->{
                    assertThat(response.getStatusCode().value()).isEqualTo(409);
                    return response.bodyTo(Map.class);
                });
        assertThat(rejected).containsEntry("finding",reason).containsEntry("outcome","PRECHECK_REQUIRED");
        assertThat(tasks.read(missing.id(),"missing_target")).isEmpty();
        assertThat(child.getBean(com.hazelcast.core.HazelcastInstance.class).getJet().getJobs()).hasSize(before);
    }

    private void verifyNestPreflight(ArtifactStore artifacts,RestClient http,String write,String connector,
            com.mongodb.client.MongoClient data,String sourceDb,String targetDb){
        var source=data.getDatabase(sourceDb);
        source.getCollection("nest_orders").insertOne(new Document("_id",102L));
        source.getCollection("nest_lines").insertOne(new Document("_id",501L).append("order_id",102L).append("local_id",8L));
        source.getCollection("nest_allocations").insertOne(new Document("_id",601L).append("line_id",501L));
        source.getCollection("nest_returns").insertOne(new Document("_id",501L).append("order_id",102L));
        source.getCollection("inventory").insertOne(new Document("_id",501L));
        data.getDatabase(targetDb).getCollection("checked_nest_orders").insertOne(new Document("_id",102L));
        artifacts.create(new SourceResource("validation_nest_input",null,connector,
                Map.of("uri",MONGO.getReplicaSetUrl(sourceDb),"isUri",true),SourceMode.SNAPSHOT,
                List.of(TableRef.literal("nest_orders"),TableRef.literal("nest_lines"),TableRef.literal("nest_allocations"),
                        TableRef.literal("nest_returns"),TableRef.literal("inventory")),null,null));
        var allocation=new Embed("a",Map.of("line_id","_id"),EmbedAs.ARRAY,"allocations",List.of("_id"),null,null,null);
        var lines=new Embed("l",Map.of("order_id","_id"),EmbedAs.ARRAY,"lines",List.of("local_id"),null,null,List.of(allocation));
        var returns=new Embed("r",Map.of("order_id","_id"),EmbedAs.ARRAY,"returns",List.of("_id"),null,null,null);
        var nest=new TransformBody.Nest(null,null,new NestRoot("o",List.of("_id"),null,null,List.of(lines,returns)));
        var step=Step.inline("assembled",FromClause.aliases(Map.of(
                "o",FromRef.literal("validation_nest_input.nest_orders"),"l",FromRef.literal("validation_nest_input.nest_lines"),
                "a",FromRef.literal("validation_nest_input.nest_allocations"),"r",FromRef.literal("validation_nest_input.nest_returns"))),nest,null);
        var flow=new PipelineResource("validation_nest_flow",null,List.of(SourceRef.spec("validation_nest_input",false)),List.of(step),null,
                new ServeBlock.Inline("serve",FromRef.literal("assembled"),
                        List.of(new SyncElement("out","validation_target",null,new RenameSpec(null,null,"checked_",null),null)),null,null),null,null);
        artifacts.create(flow);
        var discovery=http.post().uri("/api/connections:discover-schema").header("Authorization","Bearer "+write)
                .contentType(MediaType.APPLICATION_JSON).body(Map.of("id","validation_nest_input","connectorId",connector,
                        "settings",Map.of("uri",MONGO.getReplicaSetUrl(sourceDb),"isUri",true))).retrieve().body(Map.class);
        assertThat(discovery.get("tables")).isInstanceOf(List.class);
        var indexName = source.getCollection("nest_lines").createIndex(new Document("local_id",1).append("order_id",1),
                new com.mongodb.client.model.IndexOptions().unique(true));
        var sink=data.getDatabase(targetDb);
        source.runCommand(new Document("profile",2));
        sink.runCommand(new Document("profile",2));
        try {
            for(var method:List.of("COUNT","UNIQUE_KEY","FULL_COLUMN")){
                var keys=method.equals("COUNT")?Map.of():Map.of("orders",Map.of("id",UUID.randomUUID().toString(),
                        "fields",List.of(Map.of("source","_id","target","_id"))));
                var input=Map.of("pipelineId",flow.id(),"taskId","inspect_nest","expectedRevision","0","method",method,
                        "mappings",List.of(Map.of("mappingId","orders","outputId","out","sourceId","validation_nest_input","table","nest_orders")),
                        "confirmations",keys);
                var result=http.post().uri("/api/validation:evaluate").header("Authorization","Bearer "+write)
                        .contentType(MediaType.APPLICATION_JSON).body(input).retrieve().body(Map.class);
                assertThat(result).containsEntry("fingerprint",null);
                var unrelated=new HashMap<String,Object>(input);
                unrelated.put("mappings",List.of(Map.of("mappingId","orders","outputId","out",
                        "sourceId","validation_nest_input","table","inventory")));
                var invalidSave=Map.of("input",unrelated,"fingerprint","a".repeat(64),"commandId",UUID.randomUUID().toString(),
                        "historyLimit",10,"scheduleEnabled",false);
                for(var endpoint:List.of("evaluate","save")){
                    http.post().uri("/api/validation:"+endpoint).header("Authorization","Bearer "+write)
                            .contentType(MediaType.APPLICATION_JSON).body(endpoint.equals("evaluate")?unrelated:invalidSave)
                            .exchange((request,response)->{
                                assertThat(response.getStatusCode().value()).isEqualTo(400);
                                assertThat(response.bodyTo(Map.class)).containsEntry("code",ValidationError.INVALID_CONTRACT.code())
                                        .containsEntry("params",Map.of("field","selection.sourceTableScope"));
                                return null;
                            });
                }
                var mapping=(Map<?,?>)((List<?>)result.get("mappings")).getFirst();
                assertThat(mapping.get("readiness")).isEqualTo("WRITE_DISABLED");
                var facts = (List<Map<String,Object>>) mapping.get("inputs");
                assertThat(facts).hasSize(5).allSatisfy(inputTable -> {
                    assertThat(inputTable.get("present")).isEqualTo(true);
                    assertThat(inputTable.get("advancedQuery")).isEqualTo(true);
                    assertThat(inputTable.get("artifactHash").toString()).matches("[0-9a-f]{64}");
                });
                var targetInput = facts.getLast();
                assertThat(targetInput.get("readCandidate")).isEqualTo(method.equals("COUNT") ? "NATIVE_COUNT" : "ORDERED_SCAN");
                if (!method.equals("COUNT")) {
                    assertThat((String)((Map<?,?>)mapping.get("source")).get("modelVersion")).startsWith("discovery:");
                }
                var linesInput = facts.stream().filter(item -> "nest_lines".equals(item.get("table"))).findFirst().orElseThrow();
                var observedIndexes = (List<Map<String,Object>>)linesInput.get("declaredKeys");
                if (method.equals("UNIQUE_KEY")) {
                    assertThat(observedIndexes).anySatisfy(index -> assertThat(index.get("fields")).isEqualTo(List.of("local_id","order_id")));
                    source.runCommand(new Document("profile",0));
                    source.getCollection("nest_lines").dropIndex(indexName);
                    source.runCommand(new Document("profile",2));
                } else {
                    assertThat(observedIndexes).noneSatisfy(index -> assertThat(index.get("fields")).isEqualTo(List.of("local_id","order_id")));
                }
                assertThat((List<?>)mapping.get("relations")).hasSize(3);
                var relations=new HashMap<List<?>,Map<?,?>>();
                for(var item:(List<?>)mapping.get("relations")){
                    var relation=(Map<?,?>)item;
                    relations.put((List<?>)relation.get("path"),relation);
                }
                assertThat(relations.keySet()).containsExactlyInAnyOrder(List.of("lines"),List.of("lines","allocations"),List.of("returns"));
                var line=relations.get(List.of("lines"));
                assertThat(line.get("physicalIdentity")).isEqualTo(List.of());
                assertThat(line.get("memberIdentity")).isEqualTo(List.of());
                var observedSource=(Map<?,?>)line.get("source");
                assertThat((String)observedSource.get("modelVersion")).startsWith("discovery:");
                assertThat((String)observedSource.get("artifactHash")).matches("[0-9a-f]{64}");
                assertThat(observedSource.get("codecBinding")).isNull();
                var nested=relations.get(List.of("lines","allocations"));
                assertThat(((Map<?,?>)nested.get("source")).get("table")).isEqualTo("nest_allocations");
                assertThat((List<?>)nested.get("lookup")).singleElement().satisfies(item->{
                    var pair=(Map<?,?>)item;
                    assertThat(pair.get("parentField")).isEqualTo("_id");
                    assertThat(pair.get("sourceField")).isEqualTo("line_id");
                    assertThat(pair.get("domain")).isEqualTo("EXACT_NUMBER");
                });
            }
            var duplicate=Map.of("pipelineId",flow.id(),"taskId","inspect_nest","expectedRevision","0","method","COUNT",
                    "mappings",List.of(
                            Map.of("mappingId","one","outputId","out","sourceId","validation_nest_input","table","nest_orders"),
                            Map.of("mappingId","two","outputId","out","sourceId","validation_nest_input","table","nest_orders")),
                    "confirmations",Map.of());
            assertThat(http.post().uri("/api/validation:evaluate").header("Authorization","Bearer "+write)
                    .contentType(MediaType.APPLICATION_JSON).body(duplicate)
                    .<Integer>exchange((request,response)->response.getStatusCode().value())).isEqualTo(400);
            verifyJoinAndScriptPreflight(artifacts,http,write);
        } finally {
            source.runCommand(new Document("profile",0));
            sink.runCommand(new Document("profile",0));
        }
        var tables=Set.of("nest_orders","nest_lines","nest_allocations","nest_returns","inventory","checked_nest_orders","checked_inventory");
        for(var database:List.of(source,sink)){
            var commands=database.getCollection("system.profile").find().into(new ArrayList<>()).stream()
                    .map(row->row.get("command",Document.class)).filter(Objects::nonNull).toList();
            var operations=commands.stream().filter(command->command.values().stream()
                    .anyMatch(value->value instanceof String name&&tables.contains(name))).toList();
            assertThat(operations).hasSize(database == source ? 10 : 3).allSatisfy(command -> {
                assertThat(command).containsKey("listIndexes");
                assertThat(command.getString("listIndexes")).isNotIn("inventory","checked_inventory");
            });
            System.out.println("Validation metadata-only index inspections: " + operations.size());
        }
    }

    private static void verifyJoinAndScriptPreflight(ArtifactStore artifacts,RestClient http,String write){
        String source="validation_nest_input";
        var target=new ServeBlock.Inline("serve",FromRef.literal("step"),
                List.of(new SyncElement("out","validation_target",null,new RenameSpec(null,null,"checked_",null),null)),null,null);
        var join=Step.inline("step",FromClause.aliases(Map.of("o",FromRef.literal(source+".nest_orders"),
                "r",FromRef.literal(source+".nest_returns"))),new TransformBody.Join(JoinEngine.BUILTIN,
                "SELECT o._id FROM nest_orders o LEFT JOIN nest_returns r ON o._id = r.order_id"),null);
        String body="function process(event) { return event; }";
        var js=Step.inline("step",FromClause.list(FromRef.literal(source+".nest_orders")),new TransformBody.Js(body),null);
        for(var rule:List.of(join,js)){
            var pipeline="validation_"+rule.body().type()+"_flow";
            artifacts.create(new PipelineResource(pipeline,null,List.of(SourceRef.spec(source,false)),List.of(rule),null,target,null,null));
            var input=Map.of("pipelineId",pipeline,"taskId","inspect","expectedRevision","0","method","FULL_COLUMN",
                    "mappings",List.of(Map.of("mappingId","orders","outputId","out","sourceId",source,"table","nest_orders")),
                    "confirmations",Map.of("orders",Map.of("id",UUID.randomUUID().toString(),
                            "fields",List.of(Map.of("source","_id","target","_id")))));
            var result=http.post().uri("/api/validation:evaluate").header("Authorization","Bearer "+write)
                    .contentType(MediaType.APPLICATION_JSON).body(input).retrieve().body(Map.class);
            assertThat(result).containsEntry("fingerprint",null);
            var mapping=(Map<?,?>)((List<?>)result.get("mappings")).getFirst();
            assertThat(mapping.get("readiness")).isEqualTo("WRITE_DISABLED");
            if(rule.body() instanceof TransformBody.Join){
                assertThat((List<?>)mapping.get("relations")).singleElement().satisfies(item->{
                    var relation=(Map<?,?>)item;
                    assertThat(relation.get("alias")).isEqualTo("r");
                    assertThat(relation.get("direction")).isEqualTo("LEFT");
                    assertThat(relation.get("physicalIdentity")).isEqualTo(List.of());
                    assertThat(relation.get("lookup").toString()).contains("order_id","_id","EXACT_NUMBER");
                    assertThat(((Map<?,?>)relation.get("source")).get("table")).isEqualTo("nest_returns");
                });
            }else{
                assertThat(mapping.get("findings").toString()).contains(ValidationError.FULL_REPLAY_UNAVAILABLE.code());
                assertThat(mapping.get("replayRules").toString())
                        .contains(io.tapstate.core.model.canonical.CanonicalHash.ofText(body)).doesNotContain(body);
            }
        }
    }

    private void verify(boolean countOnly, boolean operatorOnly) throws Exception {
        var storage=NativeAppStorage.createOnPremWithAdmin(MONGO,"validation_http","admin","validation-password");
        var configuration = new io.tapstate.adapters.mongostore.MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5));
        try(var schema=io.tapstate.adapters.mongostore.MongoConfigurationDomain.prepareValidationSchema(
                configuration,storage.clusterId(),UUID.randomUUID());
                var cache=io.tapstate.adapters.mongostore.MongoCacheDomain.connect(new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,storage.cacheUri(),storage.cacheDatabase(),null),Duration.ofSeconds(5),"validation-http-fixture")){
            schema.prepareCache(cache);while(!schema.advance(20).ready()){}
        }
        assertThat(io.tapstate.adapters.mongostore.MongoConfigurationDomain.prepareValidationAlerts(configuration,
                storage.clusterId(), "fixture-installation", StorageBinding.Mode.OP, UUID.randomUUID()).ready()).isTrue();
        var sourceDb="http_source_"+UUID.randomUUID().toString().replace("-","");var targetDb="http_target_"+UUID.randomUUID().toString().replace("-","");
        try(var observer=MongoClients.create(storage.configurationUri())){
            try(var app=new SpringApplicationBuilder(Bootstrap.class).environment(CloudFixtureEnvironment.isolated()).run(
                    "--server.address=127.0.0.1","--server.port=0","--logging.level.root=ERROR","--tapstate.hz.member-port=0",
                    "--tapstate.hz.jet.cooperative-thread-count=2","--tapstate.store.mongo.uri="+storage.configurationUri(),
                    "--tapstate.connectors.seed-dir="+work.resolve("no-seeds"),"--tapstate.connectors.plugins-dir="+work.resolve("plugins"),
                    "--tapstate.control.auth.jwt-secret=validation-http-fixture-signing-key")){
                NativeAppStorage.awaitBusiness(app);var child=NativeAppStorage.business(app);
                String defaultArtifact = System.getProperty("tapstate.pdk.it.mongodb-jar");
                var artifact=Path.of(Objects.requireNonNull(countOnly
                        ? System.getProperty("tapstate.pdk.it.validation-count-jar", defaultArtifact)
                        : defaultArtifact));
                String connector;
                try (var bytes = Files.newInputStream(artifact)) {
                    var registered = child.getBean(LocalConnectorRuntime.class).artifacts()
                            .install(bytes, ConnectorArtifactMetadata.Origin.UPLOAD, null, null);
                    connector = registered.registration().connectorId();
                }
                var stableRow=new Document("id",1L).append("payload","same");
                observer.getDatabase(sourceDb).getCollection("orders").insertOne(stableRow);
                observer.getDatabase(targetDb).getCollection("checked_orders").insertOne(new Document(stableRow));
                var artifacts=child.getBean(ArtifactStore.class);
                artifacts.create(new SourceResource("validation_input",null,connector,Map.of("uri",MONGO.getReplicaSetUrl(sourceDb),"isUri",true),
                        SourceMode.SNAPSHOT,List.of(TableRef.literal("orders")),null,null));
                artifacts.create(new SourceResource("validation_target",null,connector,Map.of("uri",MONGO.getReplicaSetUrl(targetDb),"isUri",true),null,null,null,null));
                artifacts.create(new PipelineResource("validation_flow",null,List.of(SourceRef.spec("validation_input",false)),null,null,
                        new ServeBlock.Inline("serve",FromClause.list(FromRef.literal("validation_input.orders")),List.of(new SyncElement("out","validation_target",null,new RenameSpec(null,null,"checked_",null),null)),null,null),null,null));
                var http=RestClient.create("http://127.0.0.1:"+((WebServerApplicationContext)app).getWebServer().getPort());
                var input=Map.of("pipelineId","validation_flow","taskId","validation_task","taskGeneration",UUID.randomUUID().toString(),"expectedRevision","0","method","COUNT",
                        "mappings",List.of(Map.of("mappingId","orders","outputId","out","sourceId","validation_input","table","orders")),"confirmations",Map.of());
                assertThat(http.post().uri("/api/validation:evaluate").contentType(MediaType.APPLICATION_JSON).body(input)
                        .<Integer>exchange((request,response)->response.getStatusCode().value())).isEqualTo(401);
                var token=child.getBean(TokenService.class).create(Scope.READ);
                assertThat(http.post().uri("/api/validation:evaluate").header("Authorization","Bearer "+token).contentType(MediaType.APPLICATION_JSON).body(input)
                        .<Integer>exchange((request,response)->response.getStatusCode().value())).isEqualTo(403);
                var write=child.getBean(TokenService.class).create(Scope.WRITE);
                if (operatorOnly) {
                    verifyOperatorGate(artifacts,http,write,child);
                    verifyNestPreflight(artifacts,http,write,connector,observer,sourceDb,targetDb);
                    return;
                }
                var response=http.post().uri("/api/validation:evaluate").header("Authorization","Bearer "+write).contentType(MediaType.APPLICATION_JSON).body(input)
                        .retrieve().toEntity(Map.class);var evaluated=response.getBody();assertThat(evaluated).isNotNull();
                assertThat(response.getHeaders().getCacheControl()).isEqualTo("no-store");assertThat(evaluated.get("fingerprint")).isInstanceOf(String.class);
                assertThat(evaluated.get("configurationRevision")).isInstanceOf(String.class);assertThat(evaluated.get("premise")).isEqualTo("INITIAL_SYNC_FINISHED_AND_BOTH_SIDES_STABLE");
                var saved=Map.of("input",input,"fingerprint",evaluated.get("fingerprint"),"commandId",UUID.randomUUID().toString(),"historyLimit",10,"scheduleEnabled",false);
                var result=http.post().uri("/api/validation:save").header("Authorization","Bearer "+write).contentType(MediaType.APPLICATION_JSON).body(saved).retrieve().body(Map.class);
                assertThat(result).containsEntry("outcome","APPLIED");
                var read=http.get().uri("/api/pipelines/validation_flow/validation-tasks/validation_task").header("Authorization","Bearer "+token).retrieve().body(Map.class);
                assertThat(read).containsEntry("revision","1").containsEntry("method","COUNT").containsEntry("nextStartSequence","1");
                for(var revision:List.of(1,1.5,true)){
                    var invalid=new HashMap<String,Object>(input);invalid.put("expectedRevision",revision);
                    assertThat(http.post().uri("/api/validation:evaluate").header("Authorization","Bearer "+write).contentType(MediaType.APPLICATION_JSON).body(invalid)
                            .<Integer>exchange((request,httpResponse)->httpResponse.getStatusCode().value())).isEqualTo(400);
                }
                for(var bad:List.of(Map.of("historyLimit",1.5),Map.of("historyLimit","10"),Map.of("scheduleEnabled","false"),Map.of("unknown",true))){
                    var invalid=new HashMap<String,Object>(saved);invalid.putAll(bad);
                    assertThat(http.post().uri("/api/validation:save").header("Authorization","Bearer "+write).contentType(MediaType.APPLICATION_JSON).body(invalid)
                            .<Integer>exchange((request,httpResponse)->httpResponse.getStatusCode().value())).isEqualTo(400);
                }
                var stale=new HashMap<String,Object>(input);stale.put("taskGeneration",read.get("taskGeneration"));stale.put("expectedRevision","2");
                assertThat(http.post().uri("/api/validation:evaluate").header("Authorization","Bearer "+write).contentType(MediaType.APPLICATION_JSON).body(stale)
                        .<Integer>exchange((request,httpResponse)->httpResponse.getStatusCode().value())).isEqualTo(409);
                for(var malformed:List.of("{\"pipelineId\":\"first\",\"pipelineId\":\"second\"}"," ".repeat(256*1024+1))){
                    assertThat(http.post().uri("/api/validation:evaluate").header("Authorization","Bearer "+write).contentType(MediaType.APPLICATION_JSON).body(malformed)
                            .<Integer>exchange((request,httpResponse)->httpResponse.getStatusCode().value())).isEqualTo(400);
                }
                assertThat(http.post().uri("/api/validation:schedule-preview").header("Authorization","Bearer "+token).contentType(MediaType.APPLICATION_JSON)
                        .body(Map.of("inputRevision","1")).<Integer>exchange((request,httpResponse)->httpResponse.getStatusCode().value())).isEqualTo(400);
                var schedule=Map.of("kind","CRON","expression","*/5 * * * *","zoneId","Asia/Shanghai");
                var preview=http.post().uri("/api/validation:schedule-preview").header("Authorization","Bearer "+token).contentType(MediaType.APPLICATION_JSON)
                        .body(Map.of("schedule",schedule,"inputRevision","9007199254740993")).retrieve().body(Map.class);
                assertThat(preview).containsEntry("inputRevision","9007199254740993");assertThat((List<?>)preview.get("occurrences")).hasSize(5);
                var checkedFrames=ValidationMetadataSlots.acquire(child.getBean(ValidationMemberResources.Member.class),4,Duration.ofSeconds(2));
                try { assertThat(child.getBean(ValidationMemberResources.Member.class).snapshot().metadataFrames()).isEqualTo(4); }
                finally { checkedFrames.forEach(ValidationMemberResources.Metadata::close); }
                assertThat(child.getBean(com.hazelcast.core.HazelcastInstance.class).getJet().getJobs()).isEmpty();
                var operation=Map.of("context",evaluated.get("context"),"pipeline","validation_flow","task","validation_task","taskGeneration",read.get("taskGeneration"),
                        "revision","1","sequence","1","command",UUID.randomUUID().toString());
                assertThat(http.post().uri("/api/validation:start").header("Authorization","Bearer "+token).contentType(MediaType.APPLICATION_JSON).body(operation)
                        .<Integer>exchange((request,httpResponse)->httpResponse.getStatusCode().value())).isEqualTo(403);
                var started=http.post().uri("/api/validation:start").header("Authorization","Bearer "+write).contentType(MediaType.APPLICATION_JSON).body(operation).retrieve().body(Map.class);
                assertThat(started.get("outcome")).isIn("PENDING","ACCEPTED");
                var originalRecovery=new java.util.concurrent.atomic.AtomicBoolean();
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofMillis(100)).untilAsserted(()->{
                    var progress=http.post().uri("/api/validation:progress").header("Authorization","Bearer "+token).contentType(MediaType.APPLICATION_JSON).body(operation).retrieve().body(Map.class);
                    retryOriginalIfUnactivated(http,write,operation,started,progress,originalRecovery);
                    assertThat(progress).as("Original START receipt: %s",started).containsEntry("state","COMPLETED");
                });
                var retried=http.post().uri("/api/validation:start").header("Authorization","Bearer "+write).contentType(MediaType.APPLICATION_JSON).body(operation).retrieve().body(Map.class);
                assertThat(retried).containsEntry("state","COMPLETED");
                var stopped=http.post().uri("/api/validation:stop").header("Authorization","Bearer "+write).contentType(MediaType.APPLICATION_JSON).body(operation).retrieve().body(Map.class);
                assertThat(stopped).containsEntry("state","COMPLETED");
                var after=http.get().uri("/api/pipelines/validation_flow/validation-tasks/validation_task").header("Authorization","Bearer "+token).retrieve().body(Map.class);
                assertThat(after).containsEntry("nextStartSequence","2");
                var returnedFrames=ValidationMetadataSlots.acquire(child.getBean(ValidationMemberResources.Member.class),4,Duration.ofSeconds(5));
                try {
                    assertThat(child.getBean(ValidationMemberResources.Member.class).snapshot().metadataFrames()).isEqualTo(4);
                    assertThat(child.getBean(ValidationMemberResources.Member.class).snapshot().processReserved().bytes()).isEqualTo(2L*1024*1024);
                } finally { returnedFrames.forEach(ValidationMemberResources.Metadata::close); }
                assertThat(child.getBean(com.hazelcast.core.HazelcastInstance.class).getJet().getJobs()).hasSize(1);
                var history=http.get().uri("/api/pipelines/validation_flow/validation-tasks/validation_task/reports").header("Authorization","Bearer "+token).retrieve().body(Map.class);
                assertThat(history).containsEntry("total","1");var items=(List<?>)history.get("items");var first=(Map<?,?>)items.getFirst();var ref=(Map<?,?>)first.get("reference");
                var reportPath="/api/pipelines/validation_flow/validation-tasks/validation_task/reports/"+ref.get("run")+"?generation="+ref.get("generation")+"&sequence="+ref.get("sequence");
                assertThat(http.get().uri(reportPath.substring(0,reportPath.indexOf('?'))).header("Authorization","Bearer "+token)
                        .<Integer>exchange((request,httpResponse)->httpResponse.getStatusCode().value())).isEqualTo(400);
                assertThat(http.get().uri("/api/pipelines/validation_flow/validation-tasks/validation_task/reports/absent/roots?generation="+ref.get("generation")+"&sequence=1")
                        .header("Authorization","Bearer "+token).<Integer>exchange((request,httpResponse)->httpResponse.getStatusCode().value())).isEqualTo(404);
                var report=completedReport(http,token,reportPath);
                assertThat(report).containsEntry("method","COUNT").containsEntry("result","COMPLETE_NO_ISSUES_OBSERVED").containsEntry("physicalDrain","UNKNOWN").containsEntry("premiseVerifiedBySystem",false);
                var counts=(List<?>)report.get("counts");var count=(Map<?,?>)counts.getFirst();assertThat(count.get("source")).isEqualTo("1");assertThat(count.get("target")).isEqualTo("1");assertThat(count.get("difference")).isEqualTo("0");
                if (countOnly) return;
                var occupied=ValidationMetadataSlots.acquire(child.getBean(ValidationMemberResources.Member.class),4,Duration.ofSeconds(2));
                try{
                    assertThat(http.post().uri("/api/validation:progress").header("Authorization","Bearer "+token).contentType(MediaType.APPLICATION_JSON).body(operation)
                            .<Integer>exchange((request,httpResponse)->httpResponse.getStatusCode().value())).isEqualTo(429);
                    assertThat(http.get().uri(reportPath).header("Authorization","Bearer "+token).<Integer>exchange((request,httpResponse)->httpResponse.getStatusCode().value())).isEqualTo(429);
                }finally{occupied.forEach(ValidationMemberResources.Metadata::close);}
                for(var method:List.of("UNIQUE_KEY","FULL_COLUMN")){
                    var task=method.equals("UNIQUE_KEY")?"validation_keys":"validation_columns";
                    var confirmed=Map.of("orders",Map.of("id",UUID.randomUUID().toString(),"fields",List.of(Map.of("source","id","target","id"))));
                    var selected=new LinkedHashMap<String,Object>(input);selected.put("taskId",task);selected.put("taskGeneration",UUID.randomUUID().toString());
                    selected.put("method",method);selected.put("confirmations",confirmed);
                    var checked=http.post().uri("/api/validation:evaluate").header("Authorization","Bearer "+write).contentType(MediaType.APPLICATION_JSON).body(selected).retrieve().body(Map.class);
                    var saveSelected=Map.of("input",selected,"fingerprint",checked.get("fingerprint"),"commandId",UUID.randomUUID().toString(),"historyLimit",10,"scheduleEnabled",false);
                    var serverSaved=http.post().uri("/api/validation:save").header("Authorization","Bearer "+write).contentType(MediaType.APPLICATION_JSON).body(saveSelected).retrieve().body(Map.class);
                    assertThat(serverSaved).containsEntry("outcome","APPLIED");assertThat(serverSaved.get("taskGeneration")).isNotEqualTo(selected.get("taskGeneration"));
                    var original=Map.of("context",checked.get("context"),"pipeline","validation_flow","task",task,"taskGeneration",serverSaved.get("taskGeneration"),
                            "revision","1","sequence","1","command",UUID.randomUUID().toString());
                    var complete=runAndReport(http,write,token,original,task);
                    assertThat(complete).containsEntry("method",method).containsEntry("result","COMPLETE_NO_ISSUES_OBSERVED");
                    if(method.equals("FULL_COLUMN")){
                        observer.getDatabase(targetDb).getCollection("checked_orders").updateOne(new Document("id",1L),new Document("$set",new Document("payload","changed")));
                        var changed=new HashMap<String,Object>(original);changed.put("sequence","2");changed.put("command",UUID.randomUUID().toString());
                        var differences=runAndReport(http,write,token,changed,task);assertThat(differences).containsEntry("result","COMPLETE_WITH_OBSERVATIONS").containsEntry("rootCount","1");
                        var reference=(Map<?,?>)differences.get("reference");
                        var rootPath="/api/pipelines/validation_flow/validation-tasks/"+task+"/reports/"+reference.get("run")+"/roots";
                        var query="?generation="+reference.get("generation")+"&sequence="+reference.get("sequence");
                        var roots=http.get().uri(rootPath+query).header("Authorization","Bearer "+token).retrieve().body(Map.class);
                        assertThat(roots).containsEntry("total","1");var root=(Map<?,?>)((List<?>)roots.get("items")).getFirst();
                        String detail=http.get().uri(rootPath+"/"+root.get("id")+query).header("Authorization","Bearer "+token).retrieve().body(String.class);
                        assertThat(detail).contains("same","changed","codecBinding","observation");
                    }
                }
                var finalFrames=ValidationMetadataSlots.acquire(child.getBean(ValidationMemberResources.Member.class),4,Duration.ofSeconds(5));
                try { assertThat(child.getBean(ValidationMemberResources.Member.class).snapshot().metadataFrames()).isEqualTo(4); }
                finally { finalFrames.forEach(ValidationMemberResources.Metadata::close); }
                assertThat(child.getBean(com.hazelcast.core.HazelcastInstance.class).getJet().getJobs()).hasSize(4);
                var wall=new LinkedHashMap<String,Object>(input);wall.put("taskId","scheduled_wall");wall.put("taskGeneration",UUID.randomUUID().toString());
                var wallCheck=http.post().uri("/api/validation:evaluate").header("Authorization","Bearer "+write).contentType(MediaType.APPLICATION_JSON).body(wall).retrieve().body(Map.class);
                var anchor=java.time.Instant.now().minusSeconds(50).toString();
                var scheduleInput=Map.of("kind","INTERVAL","every","1","unit","MINUTES","anchor",anchor,"zoneId","UTC");
                var wallSave=Map.of("input",wall,"fingerprint",wallCheck.get("fingerprint"),"commandId",UUID.randomUUID().toString(),"historyLimit",10,"schedule",scheduleInput,"scheduleEnabled",true);
                var wallSaved=http.post().uri("/api/validation:save").header("Authorization","Bearer "+write).contentType(MediaType.APPLICATION_JSON).body(wallSave).retrieve().body(Map.class);
                assertThat(wallSaved).containsEntry("outcome","APPLIED");
                var nextDue=new java.util.concurrent.atomic.AtomicReference<java.time.Instant>();
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(()->{
                    var scheduled=http.get().uri("/api/pipelines/validation_flow/validation-tasks/scheduled_wall").header("Authorization","Bearer "+token).retrieve().body(Map.class);
                    var observation=(Map<?,?>)scheduled.get("scheduleObservation");assertThat(observation).isNotNull();
                    nextDue.set(java.time.Instant.parse((String)observation.get("nextDue")));
                });
                var remaining=Duration.between(java.time.Instant.now(),nextDue.get());assertThat(remaining).isLessThanOrEqualTo(Duration.ofMinutes(1));
                org.awaitility.Awaitility.await().atMost((remaining.isNegative()?Duration.ZERO:remaining).plusSeconds(15)).pollInterval(Duration.ofMillis(200)).untilAsserted(()->{
                    var observed=http.get().uri("/api/pipelines/validation_flow/validation-tasks/scheduled_wall/reports").header("Authorization","Bearer "+token).retrieve().body(Map.class);
                    assertThat(observed).containsEntry("total","1");var completed=(Map<?,?>)((List<?>)observed.get("items")).getFirst();assertThat(completed.get("terminal")).isEqualTo("COMPLETED");
                });
                var wallOff=Map.of("pipeline","validation_flow","task","scheduled_wall","taskGeneration",wallSaved.get("taskGeneration"),"expectedRevision","1","command",UUID.randomUUID().toString());
                assertThat(http.post().uri("/api/validation:schedule-disable").header("Authorization","Bearer "+write).contentType(MediaType.APPLICATION_JSON).body(wallOff).retrieve().body(Map.class))
                        .containsEntry("outcome","APPLIED");
                var columns=http.get().uri("/api/pipelines/validation_flow/validation-tasks/validation_columns").header("Authorization","Bearer "+token).retrieve().body(Map.class);
                var configured=(SourceResource)artifacts.get("validation_input").orElseThrow();var unavailable=new HashMap<>(configured.config());unavailable.put("uri","mongodb://127.0.0.1:1/unavailable?serverSelectionTimeoutMS=10");
                artifacts.replace(configured.id(),io.tapstate.core.model.canonical.CanonicalHash.of(configured),new SourceResource(configured.id(),configured.metadata(),configured.connector(),unavailable,
                        configured.mode(),configured.tables(),configured.srs(),configured.execution(),configured.experimental()));
                var off=Map.of("pipeline","validation_flow","task","validation_columns","taskGeneration",columns.get("taskGeneration"),"expectedRevision","1","command",UUID.randomUUID().toString());
                assertThat(http.post().uri("/api/validation:schedule-disable").header("Authorization","Bearer "+token).contentType(MediaType.APPLICATION_JSON).body(off)
                        .<Integer>exchange((request,httpResponse)->httpResponse.getStatusCode().value())).isEqualTo(403);
                var disabled=http.post().uri("/api/validation:schedule-disable").header("Authorization","Bearer "+write).contentType(MediaType.APPLICATION_JSON).body(off).retrieve().body(Map.class);
                assertThat(disabled).containsEntry("outcome","APPLIED").containsEntry("receiptRevision","2").containsEntry("scheduleEnabled",false);
                assertThat(http.post().uri("/api/validation:schedule-disable").header("Authorization","Bearer "+write).contentType(MediaType.APPLICATION_JSON).body(off).retrieve().body(Map.class))
                        .containsEntry("outcome","DUPLICATE");
                assertThat(child.getBean(com.hazelcast.core.HazelcastInstance.class).getJet().getJobs()).hasSize(5);

            }finally{
                for(var name:List.of(sourceDb,targetDb,storage.configurationDatabase(),storage.cacheDatabase(),storage.masterDatabase()))observer.getDatabase(name).drop();
            }
        }
    }
    private static Map runAndReport(RestClient http,String write,String read,Map<String,?> original,String task){
        var start=http.post().uri("/api/validation:start").header("Authorization","Bearer "+write).contentType(MediaType.APPLICATION_JSON).body(original).retrieve().body(Map.class);
        assertThat(start.get("outcome")).isIn("PENDING","ACCEPTED");
        var originalRecovery=new java.util.concurrent.atomic.AtomicBoolean();
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofMillis(100)).untilAsserted(()->{
            var progress=http.post().uri("/api/validation:progress").header("Authorization","Bearer "+read).contentType(MediaType.APPLICATION_JSON).body(original).retrieve().body(Map.class);
            retryOriginalIfUnactivated(http,write,original,start,progress,originalRecovery);
            assertThat(progress).as("Original START receipt: %s",start).containsEntry("state","COMPLETED");
        });
        var path="/api/pipelines/validation_flow/validation-tasks/"+task+"/reports/"+start.get("run")+"?generation="+original.get("taskGeneration")+"&sequence="+original.get("sequence");
        return completedReport(http,read,path);
    }

    private static void retryOriginalIfUnactivated(RestClient http,String write,Map<String,?> original,
            Map start,Map progress,java.util.concurrent.atomic.AtomicBoolean recovered){
        // Status reads do not activate. The caller may explicitly recover only this exact original.
        if("ACCEPTED".equals(progress.get("outcome"))&&"STARTING".equals(progress.get("state"))
                &&Boolean.FALSE.equals(progress.get("admitted"))&&Boolean.FALSE.equals(progress.get("controlUnknown"))
                &&Boolean.FALSE.equals(progress.get("retired"))&&progress.get("tables") instanceof List<?> tables&&tables.isEmpty()
                &&recovered.compareAndSet(false,true)){
            var retry=http.post().uri("/api/validation:start").header("Authorization","Bearer "+write)
                    .contentType(MediaType.APPLICATION_JSON).body(original).retrieve().body(Map.class);
            assertThat(retry.get("original")).isEqualTo(original);
            assertThat(retry.get("run")).isEqualTo(start.get("run"));
        }
    }

    private static Map completedReport(RestClient http,String token,String path){
        var completed=new java.util.concurrent.atomic.AtomicReference<Map>();
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofMillis(100))
                .ignoreExceptionsMatching(failure->failure instanceof org.springframework.web.client.HttpClientErrorException.NotFound||failure instanceof org.springframework.web.client.HttpClientErrorException.TooManyRequests).untilAsserted(()->{
                    var report=http.get().uri(path).header("Authorization","Bearer "+token).retrieve().body(Map.class);
                    assertThat(report).containsEntry("terminal","COMPLETED").containsEntry("closed",true);completed.set(report);
                });
        return completed.get();
    }

}
