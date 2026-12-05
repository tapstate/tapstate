package io.tapstate.app;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.*;
import io.tapstate.core.alerting.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.lifecycle.*;
import io.tapstate.core.model.*;
import io.tapstate.spi.store.*;
import io.tapstate.testsupport.RequiresDocker;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.*;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;
import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;

@RequiresDocker
class AlertEvaluationHostIT {
    @Container static final MongoDBContainer MONGO=new MongoDBContainer(DockerImageName.parse("mongo:7.0")).withCommand("--replSet","docker-rs","--setParameter","enableTestCommands=1");
    static final Instant T=AlertEvaluationHostTest.T;
    static final Runnable ACTIVE=()->{};
    static final Duration TTL=Duration.ofSeconds(60);
    static final AlarmKey.Scope SCOPE=new AlarmKey.Scope("installation-a","cluster-a");
    static final WorkloadOwner OWNER=new WorkloadOwner("node-a","boot-a");
    record Fixture(MongoConfigurationDomain configuration,MongoCacheDomain cache,MongoConnectionSettings settings,
            CacheBusinessScope business,PipelineIntentSnapshot intent,WorkloadClaim claim,AlertStore store,
            AlertStore.Host storeHost,AlertConfiguration.Rule rule,AlertEvaluationHost evaluator,Clock clock,AtomicReference<Instant> now){
        AlertEvaluationHost.Binding binding(java.util.function.Supplier<AlertStore.EvaluationProof> proof){
            return new AlertEvaluationHost.Binding(rule,new AlarmKey.Resource("pipeline","orders","1"),"original-producer",0,ACTIVE,proof);
        }
        AlertStore.ReadAccess reads(){return new AlertStore.ReadAccess(true,Set.of(),ACTIVE);}
    }
    @Test void realConfigurationAcceptsAndReopensStateUnderItsOriginalPreparedPipeline() {
        withFixture(f->{
            var binding=f.binding(()->new AlertStore.EvaluationProof(f.intent,ACTIVE));
            assertThat(f.evaluator.accept(binding,1,new AlertInput.Conditions(T,AlertSignal.Condition.BAD,null)))
                    .isEqualTo(AlertEvaluationHost.Result.ACCEPTED);
            var retained=f.store.state(binding.key(),f.reads()).orElseThrow();
            assertThat(retained.value().snapshot().status()).isEqualTo(AlertSnapshot.Status.FIRING);
            try(var reopened=MongoConfigurationDomain.open(f.settings,SCOPE.clusterId())){
                var view=reopened.alerts(f.storeHost,BuiltinAlarmTypes.catalog(),f.clock);
                assertThat(view.state(binding.key(),f.reads()).orElseThrow()).isEqualTo(retained);
                assertThat(view.evaluationStates(null,1).rows()).containsExactly(retained);
            }
        });
    }
    @Test void theOriginalEngineStopCanBeRecordedAfterItsReadySuccessorRegisters() {
        withFixture(f->{
            var setup=f.storeHost().setup();
            var cache=f.configuration().bindings().cachePreparation().orElseThrow().authScope();
            var lifecycles=f.configuration().alertNodeLifecycles(SCOPE,setup,ACTIVE);
            var key=new AlertNodeLifecycleStore.Key(SCOPE,"engine-node","original-boot");
            var nextKey=new AlertNodeLifecycleStore.Key(SCOPE,"engine-node","replacement-boot");
            var claimKey=new WorkloadClaimKey(SCOPE.clusterId(),WorkloadClaimType.NODE_SESSION,"engine-node");
            var original=lifecycles.register(new AlertNodeLifecycleStore.Registration(key,setup,cache,
                    new WorkloadClaimFence(claimKey,new WorkloadOwner(key.nodeId(),key.bootId()),1,0,1),
                    UUID.randomUUID().toString(),1),T,ACTIVE);
            lifecycles.register(new AlertNodeLifecycleStore.Registration(nextKey,setup,cache,
                    new WorkloadClaimFence(claimKey,new WorkloadOwner(nextKey.nodeId(),nextKey.bootId()),2,0,1),
                    UUID.randomUUID().toString(),1),T,ACTIVE);
            var producer=original.registration().producerIncarnation();
            var proof=new AtomicReference<>(new AlertStore.NodeEvidence(key.resource(),key.nodeId(),key.bootId(),1,
                    producer,ACTIVE,true,original.revision(),null));
            var deployment=AlertChannelPolicy.Deployment.ON_PREM;
            var catalog=BuiltinAlarmTypes.catalog();
            var store=f.configuration().alerts(new AlertStore.Host(SCOPE,setup,deployment,ACTIVE,null,null,
                    resource->key.resource().equals(resource)?Optional.of(proof.get()):Optional.empty(),Set.of()),catalog,f.clock());
            var header=AlertConfiguration.Header.create(AlertConfiguration.Identity.create(AlertConfiguration.Kind.RULE,SCOPE,"engine-rule"),deployment,T,"operator");
            var rule=new AlertConfiguration.Rule(header,"Node execution engine unavailable",BuiltinAlarmTypes.ENGINE_UNAVAILABLE,1,
                    new AlertConfiguration.Resources(Set.of("cluster-node"),true,Set.of()),Map.of(),null,true,null)
                    .validated(catalog).enrolled(null);
            assertThat(store.saveDefinition(null,rule,AlertNotificationPlannerIT.access())).isEqualTo(AlertStore.Outcome.STAGED);
            var evaluator=new AlertEvaluationHost(store,catalog,deployment,f.clock(),"engine-source",ACTIVE);
            var binding=new AlertEvaluationHost.Binding(rule,key.resource(),producer,0,ACTIVE);
            var bad=new AlarmDiagnostics.SafeTrace("out-of-memory",1,false,false);
            assertThat(evaluator.accept(binding,0,new AlertInput.Conditions(T,AlertSignal.Condition.BAD,bad)))
                    .isEqualTo(AlertEvaluationHost.Result.ACCEPTED);
            var fault=store.state(binding.key(),f.reads()).orElseThrow().value();
            assertThat(fault.snapshot().status()).isEqualTo(AlertSnapshot.Status.FIRING);
            assertThat(fault.episode().diagnostics().history().first().trace().text()).isEqualTo("out-of-memory");

            f.now().set(T.plusSeconds(1));
            var firstProof=proof.get();
            proof.set(new AlertStore.NodeEvidence(key.resource(),key.nodeId(),key.bootId(),1,
                    producer,ACTIVE,false,original.revision(),nextKey.bootId()));
            assertThat(evaluator.accept(binding,1,new AlertInput.Conditions(f.clock().instant(),AlertSignal.Condition.GOOD,null)))
                    .isEqualTo(AlertEvaluationHost.Result.ACCEPTED);
            var recovered=store.state(binding.key(),f.reads()).orElseThrow().value();
            assertThat(recovered.snapshot().status()).isEqualTo(AlertSnapshot.Status.RESOLVED);
            assertThat(recovered.snapshot().episodeSequence()).isEqualTo(fault.snapshot().episodeSequence());

            f.now().set(T.plusSeconds(2));
            proof.set(firstProof);
            assertThatThrownBy(()->evaluator.accept(binding,2,new AlertInput.Conditions(f.clock().instant(),AlertSignal.Condition.BAD,bad)))
                    .isInstanceOf(TapstateException.class);
            assertThat(store.state(binding.key(),f.reads()).orElseThrow().value()).isEqualTo(recovered);
        });
    }
    @Test void hotReadsCheckTheLiveMarkerAndBackgroundVerificationDetectsIndexDrift() {
        withFixture(f->{
            var key=f.binding(()->null).key();
            try(var client=MongoClients.create(f.settings().uri())){
                var db=client.getDatabase(new com.mongodb.ConnectionString(f.settings().uri()).getDatabase());
                var schema=db.getCollection("schema_migrations");
                var filter=new Document("_id","config");
                var marker=schema.find(filter).first().get("alerting",Document.class);
                schema.updateOne(filter,new Document("$set",new Document("alerting.operationId","schema-fence-test")));
                try {
                    assertThatThrownBy(()->f.store().state(key,f.reads())).isInstanceOfSatisfying(
                            TapstateException.class,error->assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
                } finally {schema.updateOne(filter,new Document("$set",new Document("alerting",marker)));}
                var episodes=db.getCollection("alert_episodes");
                var index=episodes.listIndexes().into(new ArrayList<>()).stream()
                        .filter(row->"alert_cleanup".equals(row.getString("name"))).findFirst().orElseThrow();
                episodes.dropIndex("alert_cleanup");
                try {
                    assertThat(f.store().state(key, f.reads())).isEmpty();
                    assertThat(f.configuration().inspectStructure(new MongoReadBudget(Duration.ofSeconds(5))))
                            .anySatisfy(difference -> {
                                assertThat(difference.collection()).isEqualTo("alert_episodes");
                                assertThat(difference.index()).isEqualTo("alert_cleanup");
                                assertThat(difference.problem()).isEqualTo(MongoStructureInspection.Problem.INDEX_MISSING);
                            });
                } finally {
                    episodes.createIndex(index.get("key",Document.class),new com.mongodb.client.model.IndexOptions().name("alert_cleanup"));
                }
                await().ignoreExceptionsMatching(error->error instanceof TapstateException coded
                        && coded.code()==IoError.DOCUMENT_UNREADABLE).atMost(Duration.ofSeconds(12))
                        .untilAsserted(()->assertThat(f.store().state(key,f.reads())).isEmpty());
            }
        });
    }
    @Test void expiryDuringPlanningRollsBackAndRecomputesOwnershipWithoutLosingTheOriginalEpisode() {
        withFixture(false,true,new AlarmKey.Scope("a".repeat(24),"b".repeat(24)),f->{
            var store=mock(AlertStore.class,org.mockito.AdditionalAnswers.delegatesTo(f.store));
            var advance=new AtomicBoolean();var conflicts=new AtomicInteger();
            var baseline=new AtomicReference<AlertStore.Planning>();
            doAnswer(call->{var view=f.store.planning();if(advance.compareAndSet(true,false))f.now.set(T.plusSeconds(31));return view;})
                    .when(store).planning();
            doAnswer(call->{
                var result=f.store.commit(call.getArgument(0));
                if(result==AlertStore.Outcome.CONFLICT){
                    conflicts.incrementAndGet();var afterAbort=f.store.planning();
                    assertThat(afterAbort.states()).isEqualTo(baseline.get().states());
                    assertThat(afterAbort.schedules()).isEqualTo(baseline.get().schedules());
                    assertThat(afterAbort.intents()).isEqualTo(baseline.get().intents());
                }
                return result;
            }).when(store).commit(any());
            f.evaluator.withPlanner(new AlertNotificationPlanner(store,f.clock,"planner",java.net.URI.create("https://cloud.invalid"),ACTIVE));
            var binding=f.binding(()->new AlertStore.EvaluationProof(f.intent,ACTIVE));
            assertThat(f.evaluator.accept(binding,1,new AlertInput.Conditions(T,AlertSignal.Condition.BAD,null)))
                    .isEqualTo(AlertEvaluationHost.Result.ACCEPTED);
            baseline.set(f.store.planning());
            assertThat(baseline.get().schedules()).extracting(row -> row.value().key().channelType())
                    .containsExactlyInAnyOrder(AlertChannelPolicy.CLOUD_EVENTS.typeId(), AlertChannelPolicy.CLOUD_EMAIL.typeId());
            var before=f.store.state(binding.key(),f.reads()).orElseThrow().value();
            f.now.set(T.plusSeconds(29));advance.set(true);
            assertThatCode(()->assertThat(f.evaluator.accept(binding,2,
                    new AlertInput.Conditions(T.plusSeconds(29),AlertSignal.Condition.GOOD,null)))
                    .isEqualTo(AlertEvaluationHost.Result.ACCEPTED)).doesNotThrowAnyException();
            var after=f.store.state(binding.key(),f.reads()).orElseThrow().value();
            assertThat(conflicts).hasValue(1);
            assertThat(after.owner().generation()).isEqualTo(before.owner().generation()+1);
            assertThat(after.owner().activeAt(f.clock.instant())).isTrue();
            assertThat(after.snapshot().lastSequence()).isEqualTo(2);
            assertThat(after.snapshot().lastObservedAt()).isEqualTo(T.plusSeconds(29));
            assertThat(after.episode().value().number()).isEqualTo(before.episode().value().number());
            assertThat(after.episode().value().firedAt()).isEqualTo(before.episode().value().firedAt());
            assertThat(after.episode().value().endReason()).isEqualTo(AlertSnapshot.EndReason.RECOVERED);
        });
    }
    @Test void nameAndSeverityEditsKeepTheOriginalActiveEpisodeAndItsAcceptedFrontier(){
        withFixture(f->{var originalBinding=f.binding(()->new AlertStore.EvaluationProof(f.intent,ACTIVE));
            f.evaluator.accept(originalBinding,1,new AlertInput.Conditions(T,AlertSignal.Condition.BAD,null));
            var before=f.store.state(originalBinding.key(),f.reads()).orElseThrow().value();f.now.set(T.plusSeconds(1));
            var changed=new AlertConfiguration.Rule(f.rule.header().next(f.clock.instant(),"operator"),"Renamed only",f.rule.typeId(),1,f.rule.resources(),f.rule.parameters(),AlarmSeverity.CRITICAL,true,null);
            assertThat(f.store.saveDefinition(f.rule,changed,AlertNotificationPlannerIT.access())).isEqualTo(AlertStore.Outcome.STAGED);
            var saved=(AlertConfiguration.Rule)f.store.definition(AlertConfiguration.Kind.RULE,"rule",AlertNotificationPlannerIT.access()).orElseThrow();
            var current=new AlertEvaluationHost.Binding(saved,originalBinding.resource(),originalBinding.producer(),originalBinding.sourceBindingRevision(),ACTIVE,()->new AlertStore.EvaluationProof(f.intent,ACTIVE));
            f.evaluator.tick(current);var after=f.store.state(current.key(),f.reads()).orElseThrow().value();
            assertThat(after.snapshot().status()).isEqualTo(AlertSnapshot.Status.FIRING);
            assertThat(after.snapshot().episode().number()).isEqualTo(before.snapshot().episode().number());
            assertThat(after.snapshot().episode().firedAt()).isEqualTo(before.snapshot().episode().firedAt());
            assertThat(after.snapshot().episode().severity()).isEqualTo(AlarmSeverity.CRITICAL);
            assertThat(after.snapshot().lastSequence()).isEqualTo(before.snapshot().lastSequence());
            assertThat(after.snapshot().lastObservedAt()).isEqualTo(before.snapshot().lastObservedAt());
        });
    }
    @Test void stalePipelineIntentIsRejectedInsideTheConfigurationTransaction() {
        withFixture(f->{
            var binding=f.binding(()->new AlertStore.EvaluationProof(f.intent,ACTIVE));
            assertThat(f.configuration.intents().compareAndSet(f.intent.scope(),f.intent.intentRevision(),
                    new DesiredState("orders",PipelineState.STOPPED,f.intent.desired().revision()))).isTrue();
            assertThatThrownBy(()->f.evaluator.accept(binding,1,new AlertInput.Conditions(T,AlertSignal.Condition.BAD,null)))
                    .isInstanceOf(TapstateException.class);
            assertThat(f.store.state(binding.key(),f.reads())).isEmpty();
        });
    }
    @Test void expirationAtTheFinalPureGuardRollsBackTheAlreadyStagedState() {
        withFixture(f->{
            var calls=new AtomicInteger();
            var binding=f.binding(()->new AlertStore.EvaluationProof(f.intent,()->{
                if(calls.incrementAndGet()==3)throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null);
            }));
            assertThatThrownBy(()->f.evaluator.accept(binding,1,new AlertInput.Conditions(T,AlertSignal.Condition.BAD,null)))
                    .isInstanceOf(TapstateException.class);
            assertThat(calls).hasValue(3);assertThat(f.store.state(binding.key(),f.reads())).isEmpty();
            assertThat(f.store.active(null,10,f.reads()).total()).isZero();
        });
    }
    @Test void aProductionPublicationCannotCommitAfterItsOriginalIntentChanges() {
        withFixture(f->{
            var changed=new AtomicBoolean();
            var store=mock(AlertStore.class,org.mockito.AdditionalAnswers.delegatesTo(f.store));
            doAnswer(call->{
                if(changed.compareAndSet(false,true))assertThat(f.configuration.intents().compareAndSet(f.intent.scope(),f.intent.intentRevision(),
                        new DesiredState("orders",PipelineState.STOPPED,f.intent.desired().revision()))).isTrue();
                return f.store.commit(call.getArgument(0));
            }).when(store).commit(any());
            var evaluator=new AlertEvaluationHost(store,BuiltinAlarmTypes.catalog(),f.storeHost.deployment(),f.clock,"original-intent-control",ACTIVE);
            try(var runtime=new PipelineAlertRuntime(()->new PipelineAlertRuntime.Services(store,evaluator),f.configuration.intents(),
                    (scope,claim)->Optional.of(ACTIVE),ACTIVE,f.clock)) {
                runtime.tick();await().atMost(Duration.ofSeconds(10)).until(()->runtime.health().queuedInputs()==0);
                var pass=mock(PipelineConvergencePass.class);when(pass.scope()).thenReturn(f.intent.scope());
                when(pass.intent()).thenReturn(f.intent);when(pass.claim()).thenReturn(WorkloadClaimFence.from(f.claim));
                runtime.published(pass,new Observation("orders",PipelineState.FAILED,Map.of(),Map.of(),Map.of(),null,T,List.of()),null);
                await().atMost(Duration.ofSeconds(10)).until(()->runtime.health().queuedInputs()==0);
                assertThat(changed).isTrue();assertThat(runtime.health().degraded()).isTrue();
                assertThat(f.store.active(null,10,f.reads()).total()).isZero();
                var key=new AlarmKey(f.storeHost.scope(),new AlarmKey.Resource("pipeline","orders","1"),"pipeline.failed",f.rule.header().identity().incarnation());
                assertThat(f.store.state(key,f.reads())).isEmpty();
            }
        });
    }
    @Test void asynchronousProductionFeedUsesActualConfigIntentAndCacheLeaseWithoutAnyExporter() {
        withFixture(f->{
            try(var runtime=new PipelineAlertRuntime(()->new PipelineAlertRuntime.Services(f.store,f.evaluator),f.configuration.intents(),(scope,expected)->{
                long asked=System.nanoTime();var reading=f.cache.workloadClaims(f.business).readPipeline(scope);
                if(reading.isEmpty()||!WorkloadClaimFence.from(reading.orElseThrow().claim()).equals(expected))return Optional.empty();
                long budget=reading.orElseThrow().leaseRemaining().toNanos();
                return Optional.of(()->{if(System.nanoTime()-asked>=budget)throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null);});
            },ACTIVE,f.clock)){
                runtime.tick();await().atMost(Duration.ofSeconds(10)).until(()->!runtime.health().degraded());
                var pass=mock(PipelineConvergencePass.class);when(pass.scope()).thenReturn(f.intent.scope());
                when(pass.intent()).thenReturn(f.intent);when(pass.claim()).thenReturn(WorkloadClaimFence.from(f.claim));
                runtime.published(pass,new Observation("orders",PipelineState.FAILED,Map.of(),Map.of(),Map.of(),null,T,List.of()),
                        new IllegalStateException("password=isolated-secret-must-not-survive"));
                await().atMost(Duration.ofSeconds(10)).until(()->f.store.active(null,10,f.reads()).total()==1);
                var head=f.store.active(null,10,f.reads()).rows().getFirst().value();
                assertThat(head.episode().diagnostics().status()).isEqualTo(AlertStateRecord.DiagnosticStatus.CAPTURED);
                assertThat(head.episode().diagnostics().history().first().trace().text()).doesNotContain("isolated-secret");
                assertThat(head.binding().ruleIdentity()).isEqualTo(f.rule.header().identity());
                assertThat(f.store.dueIntents(T.plusSeconds(1),null,10).rows()).isEmpty();
            }
        });
    }
    static void withFixture(java.util.function.Consumer<Fixture> test){withFixture(false,test);}
    static void withFixture(boolean withSource,java.util.function.Consumer<Fixture> test){withFixture(withSource,false,test);}
    static void withFixture(boolean withSource,boolean cloud,java.util.function.Consumer<Fixture> test){withFixture(withSource,cloud,SCOPE,test);}
    static void withFixture(boolean withSource,boolean cloud,AlarmKey.Scope fixtureScope,java.util.function.Consumer<Fixture> test){
        String suffix=UUID.randomUUID().toString().replace("-","");String configName="alert_host_config_"+suffix,cacheName="alert_host_cache_"+suffix;
        withFixture(withSource,cloud,fixtureScope,MONGO.getReplicaSetUrl(configName),MONGO.getReplicaSetUrl(cacheName),test);
    }
    static void withFixture(boolean withSource,boolean cloud,AlarmKey.Scope fixtureScope,String configUri,String cacheUri,java.util.function.Consumer<Fixture> test){
        var deployment=cloud?AlertChannelPolicy.Deployment.CLOUD_MANAGED:AlertChannelPolicy.Deployment.ON_PREM;
        String configName=new com.mongodb.ConnectionString(configUri).getDatabase(),cacheName=new com.mongodb.ConnectionString(cacheUri).getDatabase();
        try(var client=MongoClients.create(configUri);var cacheClient=MongoClients.create(cacheUri)){
            var configDb=client.getDatabase(configName);var cacheDb=cacheClient.getDatabase(cacheName);
            var settings=new MongoConnectionSettings(configUri,null,Duration.ofSeconds(5));
            var connection=new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,cacheUri,cacheName,null);
            try(var configuration=MongoConfigurationBootstrap.prepare(settings,fixtureScope.clusterId(),"installation-a","setup-a",1);
                    var cache=MongoCacheDomain.connect(connection,Duration.ofSeconds(5),"alert-host-test")){
                var setup=new StorageSetupScope(fixtureScope.clusterId(),"installation-a","setup-a",1);
                var master=new SourceResource(cloud?"atlas-store":"views",null,"mongodb",Map.of("uri","mongodb://master.invalid/master"),null,null,null,null);
                var committed=configuration.bindings().commitWithFirstCache(setup,cloud?StorageBinding.Mode.CLOUD:StorageBinding.Mode.OP,connection,master);
                var business=committed.preparation().businessScope();cache.prepareFirstAuth(committed.firstCreation().orElseThrow());cache.prepareInitialBusiness(committed.preparation(),ACTIVE);
                var pipeline=new PipelineResource("orders",null,withSource?List.of(SourceRef.spec("views",true)):List.of(),null,null,null,null,null);configuration.artifacts().create(pipeline);
                var scope=new PipelineIntentScope(fixtureScope.clusterId(),business.bindingVersion(),business.cacheIncarnation(),"orders",1);
                configuration.intents().compareAndSet(scope,0,new DesiredState("orders",PipelineState.RUNNING,CanonicalHash.of(pipeline)));
                var claims=cache.workloadClaims(business);var node=claims.acquire(new WorkloadClaimKey(fixtureScope.clusterId(),WorkloadClaimType.NODE_SESSION,"node-a"),OWNER,1,TTL).claim();
                var now=new AtomicReference<>(T);Clock clock=new Clock(){public ZoneId getZone(){return ZoneOffset.UTC;}public Clock withZone(ZoneId zone){return this;}public Instant instant(){return now.get();}};
                new PipelineFirstStatePreparer(business,configuration.preparations(),cache.pipelinePreparations(business,ACTIVE),
                        ()->Optional.of(WorkloadClaimFence.from(node)),ACTIVE,clock,TTL).prepare(scope);
                assertThat(configuration.pipelineStates().read("orders").orElseThrow().phase()).isEqualTo(PipelineStateMapping.Phase.ACTIVE);
                var intent=configuration.intents().loadForActuation("orders").orElseThrow();var claim=claims.acquirePipeline(scope,OWNER,1,TTL).claim();
                var token=new TokenRecord("operator","ADMIN","isolated-test-hash",false,T);configuration.tokens().save(token);
                var access=new AlertStore.Access(new AlertTestAuthority(AlertTestAuthority.Mechanism.MACHINE_TOKEN,"installation-a","operator","ADMIN",token.authenticationBinding(),null),ACTIVE,ACTIVE,()->"");
                var storeHost=cloud?new AlertStore.Host(fixtureScope,setup,deployment,ACTIVE,new AlertIntent.SystemRoute("managed-route","managed-binding",1),new AlertIntent.SdkTarget("managed-target",fixtureScope.clusterId(),"binding-a"),r->Optional.empty(),Set.of(AlertChannelPolicy.CLOUD_EVENTS,AlertChannelPolicy.CLOUD_EMAIL)):new AlertStore.Host(fixtureScope,setup,deployment,ACTIVE);
                var store=configuration.alerts(storeHost,BuiltinAlarmTypes.catalog(),clock);
                if(cloud)access=AlertStore.Access.cloud("operator",fixtureScope.authorityId(),"ADMIN",ACTIVE,ACTIVE);
                var header=AlertConfiguration.Header.create(AlertConfiguration.Identity.create(AlertConfiguration.Kind.RULE,fixtureScope,"rule"),deployment,T,"operator");
                var rule=new AlertConfiguration.Rule(header,"Failure","pipeline.failed",1,new AlertConfiguration.Resources(Set.of("pipeline"),true,Set.of()),Map.of(),null,true,null).validated(BuiltinAlarmTypes.catalog()).enrolled(null);
                assertThat(store.saveDefinition(null,rule,access)).isEqualTo(AlertStore.Outcome.STAGED);
                test.accept(new Fixture(configuration,cache,settings,business,intent,claim,store,storeHost,rule,
                        new AlertEvaluationHost(store,BuiltinAlarmTypes.catalog(),deployment,clock,"host-a",ACTIVE),clock,now));
            }finally{configDb.drop();cacheDb.drop();}
        }
    }
}
