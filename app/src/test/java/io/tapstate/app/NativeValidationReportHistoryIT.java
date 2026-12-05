package io.tapstate.app;

import io.tapstate.core.alerting.*;
import io.tapstate.core.validation.*;
import io.tapstate.spi.store.*;
import io.tapstate.testsupport.RequiresDocker;
import java.time.*;
import java.util.*;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import static org.assertj.core.api.Assertions.*;

/** Existing native CONFIG/CACHE originals, with no business readers or resumed Job. */
@RequiresDocker
class NativeValidationReportHistoryIT {
    @Container static final MongoDBContainer MONGO=NativeValidationOwnerReservationsIT.MONGO;
    @org.junit.jupiter.api.io.TempDir java.nio.file.Path tlsWork;

    @Test void originalSuccessReachesAnExplicitWebhookWithoutAnAlarmEpisode()throws Exception{
        AlertDeliveryNetworkIT.temp=tlsWork;
        AlertDeliveryNetworkIT.tls();
        var server=com.sun.net.httpserver.HttpsServer.create(new java.net.InetSocketAddress(java.net.InetAddress.getLoopbackAddress(),0),0);
        server.setHttpsConfigurator(new com.sun.net.httpserver.HttpsConfigurator(AlertDeliveryNetworkIT.serverTls));
        var received=new java.util.concurrent.CopyOnWriteArrayList<String>();
        server.createContext("/validation-success",exchange->{
            try(exchange){
                received.add(new String(exchange.getRequestBody().readAllBytes(),java.nio.charset.StandardCharsets.UTF_8));
                exchange.sendResponseHeaders(202,-1);
            }
        });
        server.start();
        try(var f=NativeValidationOwnerReservationsIT.Fixture.withSuccessHandoff()){
            var setup=f.configuration.bindings().load().orElseThrow().setup();
            var scope=new AlarmKey.Scope(setup.installationId(),setup.clusterId());
            var deployment=AlertChannelPolicy.Deployment.ON_PREM;
            var clock=Clock.systemUTC();
            Runnable active=()->{};
            var store=f.configuration.alerts(new AlertStore.Host(scope,setup,deployment,active)
                    .withChannels(Set.of(new AlertChannelPolicy.Capability("webhook",1,AlertChannelPolicy.Family.OP_EXTERNAL))),BuiltinAlarmTypes.catalog(),clock);
            var token=new TokenRecord("webhook-administrator","ADMIN","isolated-event-test",false,Instant.ofEpochMilli(clock.millis()));
            f.configuration.tokens().save(token);
            var actor=new AlertTestAuthority(AlertTestAuthority.Mechanism.MACHINE_TOKEN,setup.installationId(),token.tokenId(),
                    "ADMIN",token.authenticationBinding(),null);
            var management=new AlertStore.Access(actor,active,active,()->"");
            var endpoint=java.net.URI.create("https://localhost:"+server.getAddress().getPort()+"/validation-success");
            var identity=AlertConfiguration.Identity.create(AlertConfiguration.Kind.RECEIVER,scope,"event-webhook");
            var header=AlertConfiguration.Header.create(identity,deployment,clock.instant(),management.subject());
            var transport=AlertReceiver.Webhook.fromEndpoint(endpoint,AlertReceiver.Authentication.NONE,null,AlertReceiver.Trust.PRIVATE_CA);
            var receiver=new AlertReceiver(header,"Event webhook",true,1,transport,
                    AlertReceiver.CredentialReference.create(identity,AlertReceiver.authenticationIdentity(transport)));
            try(var material=new AlertStore.PrivateMaterial(null,AlertDeliveryNetworkIT.pem,endpoint)){
                assertThat(store.saveReceiver(null,receiver,material,false,management)).isEqualTo(AlertStore.Outcome.STAGED);
            }
            var route = eventRoute(store,scope,management,clock,"explicit-success","webhook",List.of(identity));
            var accepted=f.owners.reserve(f.request("FULL",1));
            assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var access=f.configuration.loadValidationAccess("flow",f.scope,f.cache,()->{});
            var original=begin(f,access,accepted.owner(),f.task,1,1,ValidationMode.FULL);
            completeFull(access,original);
            f.configuration.reconcileValidationSuccessHandoffs(f.cache,f.scope,null,8,active);
            var completion=f.configuration.validationSuccessCompletions(null,8).getFirst();
            var view=store.planning();
            var targets=ValidationEventPlanner.freeze(view,successEvent(completion),null,clock,AlertRetentionPolicy.defaults(deployment));
            assertThat(targets).hasSize(1);
            assertThat(store.freezeValidationHandoff(completion.original(),completion.completedAt(),view.version(),targets,List.of())).isTrue();
            store.advanceValidationDeliveries(completion.original(),completion.completedAt());
            var planned=targets.getFirst().frozen().identity();
            f.configuration.releaseValidationSuccessHandoff(f.cache,f.scope,completion,active);
            try(var worker=new AlertDeliveryRuntime(store,clock,"event-worker",active,
                    new AlertChannels(deployment,CloudRuntimeSettings.resolve(new CloudProperties()),clock,active,null,
                            host->new java.net.InetAddress[]{java.net.InetAddress.getLoopbackAddress()}),ignored->management)){
                worker.tick();
                AlertDeliveryRuntimeIT.settled(worker);
                assertThat(store.intent(planned,null).orElseThrow().value().state().summary()).isEqualTo(DeliveryEvidence.Outcome.ACCEPTED);
                assertThat(received).singleElement().satisfies(payload->assertThat(payload).contains("validation.succeeded",
                        completion.original().run().runId(),"flow","task",completion.completedAt().toString()));
                assertThat(store.saveDefinition(route, route.retire(clock.instant(), management.subject()), management))
                        .isEqualTo(AlertStore.Outcome.STAGED);
                var unmatched = ended(f, access, nextOwner(f, access), f.task, 1, 2);
                f.configuration.reconcileValidationSuccessHandoffs(f.cache, f.scope, null, 8, active);
                var zero = f.configuration.validationSuccessCompletions(null, 8).getFirst();
                assertThat(zero.original()).isEqualTo(unmatched.admission());
                var current = store.planning();
                assertThat(ValidationEventPlanner.freeze(current, successEvent(zero), null, clock, AlertRetentionPolicy.defaults(deployment)))
                        .isEmpty();
                assertThat(store.freezeValidationHandoff(zero.original(), zero.completedAt(), current.version(), List.of(), List.of()))
                        .isTrue();
                assertThat(store.validationHandoff(zero.original(), zero.completedAt())).hasValueSatisfying(progress ->
                        assertThat(progress.complete()).isTrue());
                f.configuration.releaseValidationSuccessHandoff(f.cache, f.scope, zero, active);
                worker.tick();
                AlertDeliveryRuntimeIT.settled(worker);
                assertThat(received).hasSize(1);
                assertThat(f.raw.getDatabase(f.configName).getCollection("alert_delivery_intents").countDocuments()).isOne();
                assertThat(f.raw.getDatabase(f.configName).getCollection("alert_episodes").countDocuments()).isZero();
            }
        }finally{server.stop(0);}
    }

    @Test void managedValidationSuccessUsesOnePermitAndRetainsTheVerifiedCloudReceipt()throws Exception{
        AlertDeliveryNetworkIT.temp=tlsWork;
        AlertDeliveryNetworkIT.tls();
        var server=com.sun.net.httpserver.HttpsServer.create(new java.net.InetSocketAddress(java.net.InetAddress.getLoopbackAddress(),0),0);
        server.setHttpsConfigurator(new com.sun.net.httpserver.HttpsConfigurator(AlertDeliveryNetworkIT.serverTls));
        var requests=new java.util.concurrent.CopyOnWriteArrayList<Map<String,Object>>();
        String org="111111111111111111111111", remote="222222222222222222222222", cluster="012345678901234567890123";
        server.createContext("/v1/api/clusters/"+cluster+"/events",exchange->{
            try(exchange){
                var body=AlertHttpModel.object(io.tapstate.core.common.JsonReader.parse(
                        new String(exchange.getRequestBody().readAllBytes(),java.nio.charset.StandardCharsets.UTF_8)));
                requests.add(body);
                var response=Map.of("code","ok","opId","fixture-request","data",Map.of("id",remote,"orgId",org,
                        "type",body.get("type"),"dedupeKey",body.get("dedupeKey"),"source","cluster","schemaVersion",1,
                        "payload",Map.of("clusterId",cluster)));
                var bytes=io.tapstate.core.common.JsonWriter.write(response).getBytes(java.nio.charset.StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type","application/json");
                exchange.sendResponseHeaders(200,bytes.length);exchange.getResponseBody().write(bytes);
            }
        });
        server.start();
        try(var f=NativeValidationOwnerReservationsIT.Fixture.withSuccessHandoff(StorageBinding.Mode.CLOUD)){
            var setup=f.configuration.bindings().load().orElseThrow().setup();
            var scope=new AlarmKey.Scope(org,setup.clusterId());
            var deployment=AlertChannelPolicy.Deployment.CLOUD_MANAGED;
            var clock=Clock.systemUTC();
            Runnable active=()->{};
            var properties=new CloudProperties();
            properties.setAtlasUri(f.settings.uri());properties.setBaseUrl("https://localhost:"+server.getAddress().getPort());
            properties.setToken("isolated-validation-token");properties.setClusterId(scope.clusterId());
            var cloud=CloudRuntimeSettings.resolve(properties);
            var host=new AlertStore.Host(scope,setup,deployment,active,new AlertIntent.SystemRoute("managed-alert-events","fixture",1),
                    new AlertIntent.SdkTarget("fixture",scope.clusterId(),"fixture"),ignored->Optional.empty(),
                    AlertChannels.capabilities(deployment,cloud,true));
            var store=f.configuration.alerts(host,BuiltinAlarmTypes.catalog(),clock);
            var accepted=f.owners.reserve(f.request("FULL",1));
            assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var access=f.configuration.loadValidationAccess("flow",f.scope,f.cache,active);
            var original=begin(f,access,accepted.owner(),f.task,1,1,ValidationMode.FULL);
            completeFull(access,original);
            f.configuration.reconcileValidationSuccessHandoffs(f.cache,f.scope,null,8,active);
            var completion=f.configuration.validationSuccessCompletions(null,8).getFirst();
            var view=store.planning();
            var targets=ValidationEventPlanner.freeze(view,successEvent(completion),cloud.baseUrl(),clock,AlertRetentionPolicy.defaults(deployment));
            assertThat(targets).hasSize(1);
            var id=targets.getFirst().frozen().identity();
            var evaluator=new AlertEvaluationHost(store,BuiltinAlarmTypes.catalog(),deployment,clock,"cloud-event-planner",active);
            try(var facts=new NativeValidationAlertFacts(f.configuration,active,new io.tapstate.core.logging.SecretRedactor());
                    var runtime=new PipelineAlertRuntime(()->new PipelineAlertRuntime.Services(store,evaluator),
                            f.configuration.intents(),(ignored,fence)->Optional.empty(),active,clock)){
                runtime.validationFacts(facts,value->f.configuration.releaseValidationSuccessHandoff(f.cache,f.scope,value,active),cloud.baseUrl());
                runtime.start();
                await(()->store.intent(id,null).isPresent()&&store.validationHandoff(completion.original(),completion.completedAt()).isEmpty());
            }
            assertThat(store.intent(id,null).orElseThrow().value().state().attemptsConsumed()).isZero();
            try(var worker=new AlertDeliveryRuntime(store,clock,"cloud-validation-worker",active,
                    new AlertChannels(deployment,cloud,clock,active,org,hostName->new java.net.InetAddress[]{java.net.InetAddress.getLoopbackAddress()},
                            AlertChannels.trust(AlertDeliveryNetworkIT.pem)),ignored->{throw new AssertionError("not a test intent");})){
                worker.tick();
                AlertDeliveryRuntimeIT.settled(worker);
                var result=store.intent(id,null).orElseThrow().value().state();
                assertThat(result.summary()).isEqualTo(DeliveryEvidence.Outcome.ACCEPTED);
                assertThat(result.acceptedReceipt().remoteId()).isEqualTo(remote);
                assertThat(result.attemptsConsumed()).isOne();
                worker.tick();
                assertThat(requests).singleElement().satisfies(body->assertThat(body).containsEntry("type","cluster.validation.succeeded")
                        .containsEntry("severity","INFO"));
            }
        }finally{server.stop(0);}
    }

    @Test void aDamagedTaskCannotStarveTheNextHealthyHistory()throws Exception{
        try(var f=new NativeValidationOwnerReservationsIT.Fixture()){
            var request=f.request("FULL",1);var accepted=f.owners.reserve(request);assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var healthy=new ValidationReportAdmission.Task("cluster","flow","z-healthy",UUID.randomUUID());
            f.tasks.create(new ValidationTaskStore.Create(healthy,f.comparison,ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT,1000),UUID.randomUUID()));
            var access=f.configuration.loadValidationAccess("flow",f.scope,f.cache,()->{});var original=ended(f,access,accepted.owner(),healthy,1,1);
            f.raw.getDatabase(f.configName).getCollection("validation_tasks").updateOne(new Document("_id.taskId","task"),new Document("$set",new Document("revision",0L)));
            try(var history=new NativeValidationReportHistory(f.configuration,f.cache,f.scope,()->WorkloadClaimFence.from(f.node),()->{},f.resources,f.process,f.owners,Clock.systemUTC())){
                var reference=new ValidationReports.Reference("flow",healthy.taskId(),ValidationMode.FULL,original.identity().runId(),healthy.generation(),1);
                await(()->access.reports().find(reference).orElseThrow().terminal()==ValidationRunState.COMPLETED);
                assertThat(f.raw.getDatabase(f.configName).getCollection("validation_tasks").find(new Document("_id.taskId","task")).first().getLong("revision")).isZero();
                assertThat(f.member.getJet().getJobs()).isEmpty();
            }
        }
    }
    @Test void expiredLocalOriginalLeavesSiblingQuotaOpenAndItsReservationReapable()throws Exception{
        var blocked=new java.util.concurrent.atomic.AtomicBoolean();
        try(var f=new NativeValidationOwnerReservationsIT.Fixture(64,2);var runs=new NativeValidationRuns(f.owners,f.resources,f.process,f.timers)){
            var saved=f.tasks.read("flow","task").orElseThrow();
            f.tasks.update(new ValidationTaskStore.Update(f.task,1,f.comparison,new ValidationTaskStore.Settings(
                    new ValidationTaskStore.Full(ValidationMethod.COUNT,1,null,false,1),saved.settings().incremental()),UUID.randomUUID()));
            var sibling=new ValidationReportAdmission.Task("cluster","flow","sibling",UUID.randomUUID());
            f.tasks.create(new ValidationTaskStore.Create(sibling,f.comparison,ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN,1000),UUID.randomUUID()));
            var first=waiting(f,runs,f.task,2,ValidationMethod.COUNT);var second=waiting(f,runs,sibling,1,ValidationMethod.FULL_COLUMN);
            assertThat(second.identity().owner()).isEqualTo(first.identity().owner());assertThat(second.countingGeneration()).isEqualTo(first.countingGeneration());
            f.localGuard=()->{if(blocked.get()&&StackWalker.getInstance().walk(frames->frames.anyMatch(frame->
                    frame.getClassName().endsWith("ValidationRunLifecycle")&&frame.getMethodName().equals("advance")
                    ||frame.getClassName().endsWith("NativeValidationOwnerReservations$Reservation")&&frame.getMethodName().equals("retainedTerminal"))))
                throw new io.tapstate.core.common.TapstateException(ValidationError.READ_FAILED,Map.of("table","lost-retirement-reply"),null);};
            blocked.set(true);runs.stop(first.identity());await(()->runs.read(first.identity()).controlUnknown());
            var access=f.configuration.loadValidationAccess("flow",f.scope,f.cache,()->{});var control=access.control();
            control.transition(new ValidationControlStore.Transition(first,ValidationRunState.STARTING,ValidationRunState.STOPPING));
            access.admissions().close(first.admission());control.transition(new ValidationControlStore.Transition(first,ValidationRunState.STOPPING,ValidationRunState.STOPPED));
            control.retire(new ValidationControlStore.Retirement(first,first.report(),ValidationRunState.STOPPED));
            ended(f,access,first.identity().owner(),f.task,2,2);
            NativeValidationReportHistory.reconcile(access,WorkloadClaimFence.from(f.node),f.tasks.read("flow","task").orElseThrow(),Clock.systemUTC(),
                    known->control.expire(new ValidationControlStore.Expiration(first.identity().owner(),known)));
            assertThat(access.history().expired(WorkloadClaimFence.from(f.node),first)).isTrue();blocked.set(false);
            await(()->{try{runs.read(first.identity());return false;}catch(io.tapstate.core.common.TapstateException removed){return true;}});
            var root=new ValidationRoot("mapping","out",new ValidationKey(List.of(ValidationKey.Part.number(1))),List.of());
            var publication=new java.util.concurrent.atomic.AtomicReference<io.tapstate.runtime.engine.validation.ValidationProblemQuota.Reservation>();
            await(()->{var value=runs.reserveConfirmed(second.identity(),root);value.ifPresent(publication::set);return value.isPresent();});
            assertThat(publication.get().permit()).isPresent();
            await(()->f.resources.snapshot().metadataFrames()==2);assertThat(runs.read(second.identity()).waiting()).isTrue();
            var third=new ValidationReportAdmission.Task("cluster","flow","third",UUID.randomUUID());
            f.tasks.create(new ValidationTaskStore.Create(third,f.comparison,ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT,1000),UUID.randomUUID()));
            var request=new ValidationOwnerRouter.Request("flow",third.taskId(),third.generation(),1,1,"FULL",UUID.randomUUID(),UUID.randomUUID().toString());
            var reserved=new java.util.concurrent.atomic.AtomicReference<ValidationOwnerRouter.Result>();
            // The live sibling may own this Pipeline's nonblocking control turn. Acquire the turn,
            // then reserve exactly once; a reservation refusal must not be retried as success.
            await(()->reserved.get()!=null||f.owners.control("flow",()->reserved.set(f.owners.reserve(request))));
            assertThat(reserved.get().outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            runs.stop(second.identity());await(()->f.resources.snapshot().processors()==1);
        }finally{blocked.set(false);}
    }
    @Test void rebuiltContextMirrorsPendingFactsAndNextOwnerExpiresBothDomainsWithoutRebirth()throws Exception{
        try(var f=new NativeValidationOwnerReservationsIT.Fixture()){
            var old=f.tasks.read("flow","task").orElseThrow();
            var settings=new ValidationTaskStore.Settings(new ValidationTaskStore.Full(ValidationMethod.COUNT,1,null,false,1),old.settings().incremental());
            f.tasks.update(new ValidationTaskStore.Update(f.task,1,f.comparison,settings,UUID.randomUUID()));
            var request=new ValidationOwnerRouter.Request("flow","task",f.task.generation(),2,1,"FULL",UUID.randomUUID(),UUID.randomUUID().toString());
            var accepted=f.owners.reserve(request);assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var access=f.configuration.loadValidationAccess("flow",f.scope,f.cache,()->{});var originals=new ArrayList<ValidationControlStore.Run>();
            var owner=accepted.owner();
            for(int sequence=1;sequence<=3;sequence++){
                originals.add(ended(f,access,owner,sequence));
                if(sequence<3){
                    var claims=access.claims();var key=ValidationClaims.key("cluster","flow");var held=claims.read(key).orElseThrow().claim();
                    assertThat(claims.release(held)).isTrue();var next=claims.acquire(key,held.owner(),1,Duration.ofMinutes(5));assertThat(next.acquired()).isTrue();
                    owner=ValidationClaims.owner("flow",claims.advanceExecution(next.claim(),1,Set.of("node")).orElseThrow());
                }
            }
            var pending=access.reports().history("flow","task",ValidationMode.FULL,new ValidationReports.Paging(0,10));
            assertThat(pending.items()).hasSize(3).allSatisfy(report->assertThat(report.terminal()).isNull());
            f.owners.close();f.resources.close();
            var held=access.claims().read(ValidationClaims.key("cluster","flow")).orElseThrow().claim();access.claims().release(held);
            var fresh=f.process.bind("cluster","node","boot",4,()->{});
            try(var replacement=f.owner(fresh);var history=new NativeValidationReportHistory(f.configuration,f.cache,f.scope,
                    ()->WorkloadClaimFence.from(f.node),()->{},fresh,f.process,replacement,Clock.systemUTC())){
                await(()->access.reports().history("flow","task",ValidationMode.FULL,new ValidationReports.Paging(0,10)).items().size()==1);
                var kept=access.reports().history("flow","task",ValidationMode.FULL,new ValidationReports.Paging(0,10)).items().getFirst();
                assertThat(kept.reference().runId()).isEqualTo("original-3");assertThat(kept.terminal()).isEqualTo(ValidationRunState.COMPLETED);
                assertThat(kept.endedAt()).isNotNull();assertThat(f.member.getJet().getJobs()).isEmpty();
                assertThat(f.raw.getDatabase(f.cacheName).getCollection("validation_runs").countDocuments(new Document("_id.kind","run"))).isEqualTo(3);
                assertThat(access.claims().read(ValidationClaims.key("cluster","flow")).orElseThrow().leased()).isFalse();
                var next=ownerControl(replacement,()->replacement.reserve(new ValidationOwnerRouter.Request("flow","task",f.task.generation(),2,4,"FULL",UUID.randomUUID(),UUID.randomUUID().toString())));
                assertThat(next.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
                assertThat(access.control().snapshot(next.owner()).retainedRuns()).isOne();
                assertThat(access.control().snapshot(next.owner()).countingGeneration()).isEqualTo(3);
                assertThat(f.member.getJet().getJobs()).isEmpty();
                for(int index=0;index<2;index++){
                    var original=originals.get(index);assertThat(access.history().expired(WorkloadClaimFence.from(f.node),original)).isTrue();
                    assertThat(access.admissions().open(new ValidationReportAdmission.Open(original.admission(),original.snapshot())))
                            .isIn(ValidationReportAdmission.Birth.CLOSED,ValidationReportAdmission.Birth.STALE);
                    assertThat(access.reports().mirror(new ValidationReports.TerminalMirror(new ValidationControlStore.Status(original,ValidationRunState.COMPLETED,true,kept.endedAt()),Instant.now(),null,null)))
                            .isEqualTo(ValidationReports.Mirror.CLOSED_OR_EXPIRED);
                }
                assertThat(fresh.snapshot().processors()).isOne();
            }finally{fresh.close();}
        }
    }
    @Test void durableFullCompletionOnlyCoversIndependentFailuresBeforeItsOriginalPermission()throws Exception{
        try(var f=NativeValidationOwnerReservationsIT.Fixture.withSuccessHandoff();
                var facts=new NativeValidationAlertFacts(f.configuration,()->{},new io.tapstate.core.logging.SecretRedactor())){
            var node=WorkloadClaimFence.from(f.node);
            var accepted=f.owners.reserve(f.request("FULL",1));
            assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var access=f.configuration.loadValidationAccess("flow",f.scope,f.cache,()->{});
            var full1=begin(f,access,accepted.owner(),f.task,1,1,ValidationMode.FULL);
            var first=failIncremental(f,access,accepted.owner(),1);
            var faultRule=new SharedValidationFault(f);
            var diagnosis=NativeValidationReportFailure.capture(new io.tapstate.core.common.TapstateException(
                    ValidationError.READ_FAILED,Map.of("table","orders"),null),new io.tapstate.core.logging.SecretRedactor());
            facts.retired(first,diagnosis);
            await(()->facts.snapshot().complete()&&facts.snapshot().failures().size()==1);
            var opened=facts.snapshot().failures().getFirst();
            assertThat(opened.firstLaterFullSequence()).isEqualTo(2);
            assertThat(faultRule.failure(opened)).isEqualTo(AlertEvaluationHost.Result.ACCEPTED);
            completeFull(access,full1);
            f.configuration.reconcileValidationSuccessHandoffs(f.cache,f.scope,null,8,()->{});
            var success1=facts.successes(null,8).getFirst();
            assertThat(success1.original()).isEqualTo(full1.admission());
            assertThat(facts.snapshot().provesRecovery(opened.occurrence(),opened.errorCode(),success1)).isFalse();

            var owner2=nextOwner(f,access);
            var full2=begin(f,access,owner2,f.task,1,2,ValidationMode.FULL);
            facts.retired(first,diagnosis);
            await(()->facts.snapshot().complete());
            assertThat(facts.snapshot().failures()).containsExactly(opened);
            var second=failIncremental(f,access,owner2,2);
            facts.retired(second,diagnosis);
            await(()->facts.snapshot().complete()&&facts.snapshot().failures().size()==2);
            var secondFailure=facts.snapshot().failures().getLast();
            assertThat(faultRule.failure(secondFailure)).isEqualTo(AlertEvaluationHost.Result.ACCEPTED);
            assertThat(faultRule.failure(opened)).isEqualTo(AlertEvaluationHost.Result.IGNORED);
            assertThat(faultRule.head().validationFault().occurrences()).hasSize(2);
            assertThat(faultRule.head().validationFault().recoveryFloor()).isEqualTo(3);
            completeFull(access,full2);
            var owner3=nextOwner(f,access);
            var full3=begin(f,access,owner3,f.task,1,3,ValidationMode.FULL);
            completeFull(access,full3);
            f.configuration.reconcileValidationSuccessHandoffs(f.cache,f.scope,null,8,()->{});

            try(var restarted=new NativeValidationAlertFacts(f.configuration,()->{},new io.tapstate.core.logging.SecretRedactor())){
                var replay=restarted.successes(null,8);
                assertThat(replay).hasSize(3).contains(success1);
                assertThat(replay.stream().map(value->value.original().run().runId())).doesNotHaveDuplicates();
                var success2=replay.stream().filter(value->value.original().equals(full2.admission())).findFirst().orElseThrow();
                var success3=replay.stream().filter(value->value.original().equals(full3.admission())).findFirst().orElseThrow();
                assertThat(success3.completedAt()).isEqualTo(access.history().terminal(node,full3).orElseThrow().endedAt());
                assertThat(facts.snapshot().provesRecovery(opened.occurrence(),opened.errorCode(),success2)).isFalse();
                assertThat(facts.snapshot().provesRecovery(opened.occurrence(),opened.errorCode(),success3)).isTrue();
                assertThat(faultRule.success(success2)).isEqualTo(AlertEvaluationHost.Result.IGNORED);
                assertThat(faultRule.head().snapshot().status()).isEqualTo(AlertSnapshot.Status.FIRING);
                var invented=new io.tapstate.adapters.mongostore.MongoConfigurationDomain.ValidationSuccessCompletion(
                        success3.key(),success3.original(),success3.completedAt().plusMillis(1));
                assertThatThrownBy(()->faultRule.success(invented)).isInstanceOf(io.tapstate.core.common.TapstateException.class);
                var originalRound=new AlertStore.ValidationRecovery(faultRule.last.key(),faultRule.head().snapshot().episodeSequence());
                var view=faultRule.store.planning();
                assertThat(faultRule.store.freezeValidationHandoff(success3.original(),success3.completedAt(),
                        view.version(),List.of(),List.of(originalRound))).isTrue();
                f.configuration.releaseValidationSuccessHandoff(f.cache,f.scope,success3,()->{});
                assertThat(faultRule.store.validationHandoff(success3.original(),success3.completedAt())).hasValueSatisfying(progress->{
                    assertThat(progress.deliveriesPending()).isFalse();
                    assertThat(progress.complete()).isFalse();
                    assertThat(progress.recovery()).isEqualTo(originalRound);
                });
                assertThat(faultRule.success(success3,originalRound.episode())).isEqualTo(AlertEvaluationHost.Result.ACCEPTED);
                faultRule.store.advanceValidationRecovery(success3.original(),success3.completedAt(),originalRound);
                assertThat(faultRule.store.validationHandoff(success3.original(),success3.completedAt()))
                        .hasValueSatisfying(progress->assertThat(progress.complete()).isTrue());
                assertThat(faultRule.head().snapshot().status()).isEqualTo(AlertSnapshot.Status.RESOLVED);
                assertThat(faultRule.failure(opened)).isEqualTo(AlertEvaluationHost.Result.IGNORED);
                var recreated=new ValidationReportAdmission.Task("cluster","flow","task",UUID.randomUUID());
                var replacement=new NativeValidationAlertFacts.Occurrence(recreated,opened.occurrence().mode(),opened.occurrence().command(),null,null);
                assertThat(facts.snapshot().provesRecovery(replacement,opened.errorCode(),success3)).isFalse();
                assertThat(f.tasks.close(f.task)).isEqualTo(ValidationReportAdmission.Closure.CLOSED);
                assertThat(f.raw.getDatabase(f.configName).getCollection("validation_tasks")
                        .deleteOne(new Document("_id.taskId","task").append("closed",true)).getDeletedCount()).isOne();
                assertThat(f.tasks.create(new ValidationTaskStore.Create(recreated,f.comparison,
                        ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT,1000),UUID.randomUUID())))
                        .isEqualTo(ValidationTaskStore.Write.APPLIED);
                facts.retired(first,diagnosis);
                await(()->facts.snapshot().complete());
                assertThat(restarted.successes(null,8)).contains(success3);
                assertThat(f.configuration.validationFullRecoveryFloor(f.task,null,()->{})).isEmpty();
                assertThat(f.configuration.validationFullRecoveryFloor(recreated,null,()->{})).contains(1L);
                f.configuration.releaseValidationSuccessHandoff(f.cache,f.scope,success3,()->{});
                assertThat(faultRule.store.validationHandoff(success3.original(),success3.completedAt())).isEmpty();
            }
        }
    }

    @Test void validationSuccessTargetsStayFrozenAcrossConfigRestartAndRevocation()throws Exception{
        try(var f=NativeValidationOwnerReservationsIT.Fixture.withSuccessHandoff()){
            var setup=f.configuration.bindings().load().orElseThrow().setup();
            var scope=new AlarmKey.Scope(setup.installationId(),setup.clusterId());
            var deployment=AlertChannelPolicy.Deployment.ON_PREM;
            var host=new AlertStore.Host(scope,setup,deployment,()->{}).withChannels(Set.of(new AlertChannelPolicy.Capability("email",1,AlertChannelPolicy.Family.OP_EXTERNAL)));
            var clock=Clock.systemUTC();
            var catalog=BuiltinAlarmTypes.catalog();
            var store=f.configuration.alerts(host,catalog,clock);
            var token=new TokenRecord("event-administrator","ADMIN","isolated-event-test",false,Instant.ofEpochMilli(clock.millis()));
            f.configuration.tokens().save(token);
            var authority=new AlertTestAuthority(AlertTestAuthority.Mechanism.MACHINE_TOKEN,setup.installationId(),token.tokenId(),
                    "ADMIN",token.authenticationBinding(),null);
            var management=new AlertStore.Access(authority,()->{},()->{},()->"");
            var read=new AlertStore.ReadAccess(true,Set.of(),()->{});
            var accepted=f.owners.reserve(f.request("FULL",1));
            assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var access=f.configuration.loadValidationAccess("flow",f.scope,f.cache,()->{});
            var original=begin(f,access,accepted.owner(),f.task,1,1,ValidationMode.FULL);
            completeFull(access,original);
            f.configuration.reconcileValidationSuccessHandoffs(f.cache,f.scope,null,8,()->{});
            var completion=f.configuration.validationSuccessCompletions(null,8).getFirst();
            var event=successEvent(completion);
            var oldView=store.planning();
            assertThat(ValidationEventPlanner.freeze(oldView,event,null,clock,AlertRetentionPolicy.defaults(deployment))).isEmpty();

            var targets=new ArrayList<AlertConfiguration.Identity>();
            for(int i=0;i<4;i++)targets.add(eventReceiver(store,scope,management,clock,"receiver-"+i,i<3?32:5));
            var route=eventRoute(store,scope,management,clock,"original-route",targets);
            assertThat(store.freezeValidationHandoff(completion.original(),completion.completedAt(),oldView.version(),List.of(),List.of())).isFalse();
            var view=store.planning();
            var planned=ValidationEventPlanner.freeze(view,event,null,clock,AlertRetentionPolicy.defaults(deployment));
            assertThat(planned).hasSize(101);
            assertThat(store.freezeValidationHandoff(completion.original(),completion.completedAt(),view.version(),planned,List.of())).isTrue();
            store.advanceValidationDeliveries(completion.original(),completion.completedAt());
            var intents=f.raw.getDatabase(f.configName).getCollection("alert_delivery_intents");
            assertThat(intents.countDocuments()).isEqualTo(100);

            var newcomer=eventReceiver(store,scope,management,clock,"new-receiver",1);
            eventRoute(store,scope,management,clock,"late-route",List.of(newcomer));
            var disabled=route.edit(route.name(),route.match(),false,route.channels(),route.groupBy(),route.grouping(),route.inhibition(),clock.instant(),token.tokenId());
            assertThat(store.saveDefinition(route,disabled,management)).isEqualTo(AlertStore.Outcome.STAGED);

            try(var reopened=io.tapstate.adapters.mongostore.MongoConfigurationDomain.open(f.settings,scope.clusterId())){
                var restarted=reopened.alerts(host,catalog,clock);
                var latest=restarted.planning();
                var late=ValidationEventPlanner.freeze(latest,event,null,clock,AlertRetentionPolicy.defaults(deployment));
                assertThat(late).hasSize(1);
                assertThat(restarted.freezeValidationHandoff(completion.original(),completion.completedAt(),latest.version(),late,List.of())).isTrue();
                restarted.advanceValidationDeliveries(completion.original(),completion.completedAt());
                restarted.advanceValidationDeliveries(completion.original(),completion.completedAt());
                assertThat(intents.countDocuments()).isEqualTo(101);
                assertThat(intents.find().projection(new Document("_id.deliveryId",1)).map(row->row.get("_id",Document.class).getString("deliveryId")))
                        .containsExactlyInAnyOrderElementsOf(planned.stream().map(target->target.frozen().identity().deliveryId()).toList());
                var frozen=restarted.intent(planned.getLast().frozen().identity(),null).orElseThrow();
                var now=clock.instant();
                var claimed=AlertIntentControl.claim(frozen.value(),"worker",now,now.plusSeconds(30));
                var permit=AlertDeliveryProgress.grant(claimed,"worker",UUID.randomUUID().toString(),now);
                assertThatThrownBy(()->restarted.commit(new AlertStore.Commit(AlertStore.CommitKind.PERMIT,null,
                        List.of(new AlertStore.IntentChange(frozen,permit)),List.of()))).isInstanceOf(io.tapstate.core.common.TapstateException.class);
                assertThat(restarted.intent(frozen.value().frozen().identity(),null).orElseThrow().value().state().attemptsConsumed()).isZero();
                assertThat(restarted.deliveries(null,100,null,null,read).rows()).hasSize(100);
                assertThat(restarted.validationHandoff(completion.original(),completion.completedAt()))
                        .hasValueSatisfying(progress->assertThat(progress.complete()).isTrue());
                f.configuration.releaseValidationSuccessHandoff(f.cache,f.scope,completion,()->{});
                assertThat(restarted.validationHandoff(completion.original(),completion.completedAt())).isEmpty();
                assertThat(intents.countDocuments()).isEqualTo(101);
            }
        }
    }

    private static AlertIntent.ValidationSuccess successEvent(io.tapstate.adapters.mongostore.MongoConfigurationDomain.ValidationSuccessCompletion complete){
        var original=complete.original();
        return new AlertIntent.ValidationSuccess(complete.key(),complete.completedAt(),new AlertIntent.BusinessFields(
                BuiltinAlarmTypes.VALIDATION_SUCCEEDED,Map.of("pipelineId",original.task().pipelineId(),
                "taskId",original.task().taskId(),"runId",original.run().runId())),original.task().generation());
    }

    private static AlertConfiguration.Identity eventReceiver(AlertStore store,AlarmKey.Scope scope,AlertStore.Access access,
            Clock clock,String name,int count){
        var identity=AlertConfiguration.Identity.create(AlertConfiguration.Kind.RECEIVER,scope,name);
        var header=AlertConfiguration.Header.create(identity,AlertChannelPolicy.Deployment.ON_PREM,clock.instant(),access.subject());
        var addresses=java.util.stream.IntStream.range(0,count).mapToObj(index->name+"-"+index+"@example.org").toList();
        var email=new AlertReceiver.Email("mail.example.org",587,AlertReceiver.Encryption.STARTTLS_REQUIRED,AlertReceiver.Authentication.NONE,
                null,"alerts@example.org",addresses,AlertReceiver.Trust.SYSTEM);
        assertThat(store.saveReceiver(null,new AlertReceiver(header,name,true,1,email,null),null,false,access)).isEqualTo(AlertStore.Outcome.STAGED);
        return identity;
    }

    private static AlertConfiguration.Subscription eventRoute(AlertStore store,AlarmKey.Scope scope,AlertStore.Access access,
            Clock clock,String id,List<AlertConfiguration.Identity> receivers){
        return eventRoute(store,scope,access,clock,id,"email",receivers);
    }

    private static AlertConfiguration.Subscription eventRoute(AlertStore store,AlarmKey.Scope scope,AlertStore.Access access,
            Clock clock,String id,String channel,List<AlertConfiguration.Identity> receivers){
        var identity=AlertConfiguration.Identity.create(AlertConfiguration.Kind.SUBSCRIPTION,scope,id);
        var header=AlertConfiguration.Header.create(identity,AlertChannelPolicy.Deployment.ON_PREM,clock.instant(),access.subject());
        var route=new AlertConfiguration.Subscription(header,id,new AlertConfiguration.Match(
                new AlertConfiguration.Resources(Set.of(ValidationFaultEvidence.RESOURCE_KIND),true,Set.of()),
                Set.of(BuiltinAlarmTypes.VALIDATION_SUCCEEDED),Set.of()),true,
                List.of(new AlertConfiguration.RouteChannel(channel,receivers,MessageSettings.empty())),Set.of(),
                new AlertGroupingClock.Policy(Duration.ZERO,Duration.ofSeconds(1),Duration.ofHours(1)),List.of());
        assertThat(store.saveDefinition(null,route,access)).isEqualTo(AlertStore.Outcome.STAGED);
        return (AlertConfiguration.Subscription)store.definition(AlertConfiguration.Kind.SUBSCRIPTION,id,access).orElseThrow();
    }

    private static final class SharedValidationFault {
        private static final Runnable ACTIVE=()->{};
        private final AlertStore store;
        private final AlertEvaluationHost evaluator;
        private final AlertConfiguration.Rule rule;
        private final Clock clock;
        private AlertEvaluationHost.Binding last;

        SharedValidationFault(NativeValidationOwnerReservationsIT.Fixture f){
            var setup=f.configuration.bindings().load().orElseThrow().setup();
            var scope=new AlarmKey.Scope(setup.installationId(),setup.clusterId());
            var deployment=AlertChannelPolicy.Deployment.ON_PREM;
            var catalog=BuiltinAlarmTypes.catalog();
            clock=Clock.systemUTC();
            store=f.configuration.alerts(new AlertStore.Host(scope,setup,deployment,ACTIVE),catalog,clock);
            var token=new TokenRecord("operator","ADMIN","isolated-validation-alert-hash",false,Instant.ofEpochMilli(clock.millis()));
            f.configuration.tokens().save(token);
            var authority=new AlertTestAuthority(AlertTestAuthority.Mechanism.MACHINE_TOKEN,setup.installationId(),"operator",
                    "ADMIN",token.authenticationBinding(),null);
            var access=new AlertStore.Access(authority,ACTIVE,ACTIVE,()->"");
            var identity=AlertConfiguration.Identity.create(AlertConfiguration.Kind.RULE,scope,"validation-fault");
            var header=AlertConfiguration.Header.create(identity,deployment,clock.instant(),"operator");
            var created=new AlertConfiguration.Rule(header,"Validation failed",BuiltinAlarmTypes.VALIDATION_FAILED,1,
                    new AlertConfiguration.Resources(Set.of(ValidationFaultEvidence.RESOURCE_KIND),true,Set.of()),
                    Map.of(),null,true,null).validated(catalog);
            assertThat(store.saveDefinition(null,created,access)).isEqualTo(AlertStore.Outcome.STAGED);
            rule=(AlertConfiguration.Rule)store.definition(AlertConfiguration.Kind.RULE,identity.id(),access).orElseThrow();
            evaluator=new AlertEvaluationHost(store,catalog,deployment,clock,"validation-test",ACTIVE);
        }

        AlertEvaluationHost.Result failure(NativeValidationAlertFacts.Failure failure){
            var occurrence=failure.occurrence();
            var task=new ValidationFaultEvidence.Task(occurrence.task().pipelineId(),occurrence.task().taskId(),
                    occurrence.task().generation(),failure.errorCode());
            var input=new AlertInput.Validation(clock.instant(),task,ValidationFaultEvidence.digest(List.of(occurrence.command())),
                    failure.runId(),failure.occurredAt(),failure.firstLaterFullSequence(),false);
            return accept(input,null,null,null);
        }

        AlertEvaluationHost.Result success(io.tapstate.adapters.mongostore.MongoConfigurationDomain.ValidationSuccessCompletion receipt){
            return success(receipt,null);
        }

        AlertEvaluationHost.Result success(io.tapstate.adapters.mongostore.MongoConfigurationDomain.ValidationSuccessCompletion receipt,Long episode){
            var start=receipt.original();
            var input=new AlertInput.Validation(clock.instant(),head().validationFault().task(),null,start.run().runId(),
                    receipt.completedAt(),start.sequence(),true);
            return accept(input,start,receipt.completedAt(),episode);
        }

        private AlertEvaluationHost.Result accept(AlertInput.Validation input,ValidationReportAdmission.Start start,Instant completedAt,Long episode){
            var proof=new AlertStore.ValidationEvaluation(input,start,completedAt,episode);
            last=new AlertEvaluationHost.Binding(rule,input.task().resource(),"validation-task",0,ACTIVE,
                    ()->new AlertStore.EvaluationProof(null,ACTIVE,proof));
            var retained=store.state(last.key(),new AlertStore.ReadAccess(true,Set.of(),ACTIVE));
            return evaluator.accept(last,0,input,true,retained);
        }

        AlertStateRecord.Head head(){return store.state(last.key(),new AlertStore.ReadAccess(true,Set.of(),ACTIVE)).orElseThrow().value();}
    }

    private static ValidationOwner nextOwner(NativeValidationOwnerReservationsIT.Fixture f,
            io.tapstate.adapters.mongostore.MongoConfigurationDomain.ValidationAccess access){
        var claims=access.claims();
        var key=ValidationClaims.key("cluster","flow");
        var old=claims.read(key).orElseThrow().claim();
        assertThat(claims.release(old)).isTrue();
        var acquired=claims.acquire(key,old.owner(),1,Duration.ofMinutes(5));
        assertThat(acquired.acquired()).isTrue();
        var current=acquired.claim();
        return ValidationClaims.owner("flow",claims.advanceExecution(current,1,Set.of(f.node.owner().nodeId())).orElseThrow());
    }

    private static ValidationControlStore.Status failIncremental(NativeValidationOwnerReservationsIT.Fixture f,
            io.tapstate.adapters.mongostore.MongoConfigurationDomain.ValidationAccess access,ValidationOwner owner,int sequence){
        var original=begin(f,access,owner,f.task,1,sequence,ValidationMode.INCREMENTAL);
        var control=access.control();
        access.admissions().close(original.admission());
        assertThat(control.transition(new ValidationControlStore.Transition(original,ValidationRunState.STARTING,ValidationRunState.FAILED)))
                .isEqualTo(ValidationControlStore.Mutation.APPLIED);
        assertThat(control.retire(new ValidationControlStore.Retirement(original,original.report(),ValidationRunState.FAILED)))
                .isEqualTo(ValidationControlStore.Mutation.APPLIED);
        return access.history().terminal(WorkloadClaimFence.from(f.node),original).orElseThrow();
    }

    private static ValidationControlStore.Run ended(NativeValidationOwnerReservationsIT.Fixture f,
            io.tapstate.adapters.mongostore.MongoConfigurationDomain.ValidationAccess access,ValidationOwner owner,int sequence){
        return ended(f,access,owner,f.task,2,sequence);
    }
    private static ValidationControlStore.Run ended(NativeValidationOwnerReservationsIT.Fixture f,
            io.tapstate.adapters.mongostore.MongoConfigurationDomain.ValidationAccess access,ValidationOwner owner,ValidationReportAdmission.Task task,long revision,int sequence){
        var original=begin(f,access,owner,task,revision,sequence,ValidationMode.FULL);
        completeFull(access,original);
        return original;
    }
    private static ValidationControlStore.Run begin(NativeValidationOwnerReservationsIT.Fixture f,
            io.tapstate.adapters.mongostore.MongoConfigurationDomain.ValidationAccess access,ValidationOwner owner,
            ValidationReportAdmission.Task task,long revision,int sequence,ValidationMode mode){
        var spec=new ValidationRunSpec(f.comparison,mode,mode==ValidationMode.FULL?ValidationMethod.COUNT:ValidationMethod.FULL_COLUMN);
        var id=(mode==ValidationMode.FULL?"original-":"incremental-")+sequence;
        var identity=new ValidationRunIdentity(owner,task.taskId(),id,mode,spec.fingerprint(),1,"rules");
        var start=new ValidationReportAdmission.Start(task,revision,sequence,UUID.randomUUID().toString(),identity);
        assertThat(access.admissions().reserve(start)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
        var ledger=access.control().snapshot(owner);var original=new ValidationControlStore.Run(identity,ledger.countingGeneration()+(ledger.closed()?1:0),start,spec);
        assertThat(access.control().join(original)).isEqualTo(ValidationControlStore.Join.JOINED);
        assertThat(access.admissions().open(new ValidationReportAdmission.Open(start,spec))).isEqualTo(ValidationReportAdmission.Birth.CREATED);
        return original;
    }
    private static void completeFull(io.tapstate.adapters.mongostore.MongoConfigurationDomain.ValidationAccess access,ValidationControlStore.Run original){
        var start=original.admission();
        var read=new ValidationCheckEvent.ReadBoundary("count","v1",Instant.EPOCH,Instant.EPOCH);
        access.results().publishCount(new ValidationResultStore.CountWrite(start.report(),original.snapshot(),new ValidationCountCheck(original.identity(),"mapping","out",1,1,read,read)));
        access.control().transition(new ValidationControlStore.Transition(original,ValidationRunState.STARTING,ValidationRunState.RUNNING));
        access.admissions().close(start);
        access.control().transition(new ValidationControlStore.Transition(original,ValidationRunState.RUNNING,ValidationRunState.COMPLETED));
        access.control().retire(new ValidationControlStore.Retirement(original,start.report(),ValidationRunState.COMPLETED));
    }
    @Test void aCommittedSiblingJoinWithLostReplyKeepsItsPendingQuotaThroughLastLocalRetirement() throws Exception {
        try(var f=new NativeValidationOwnerReservationsIT.Fixture();var runs=new NativeValidationRuns(f.owners,f.resources,f.process,f.timers)) {
            f.tasks.update(new ValidationTaskStore.Update(f.task,1,f.comparison,ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN,1000),UUID.randomUUID()));
            var first=waiting(f,runs,f.task,2,ValidationMethod.FULL_COLUMN);
            var sibling=new ValidationReportAdmission.Task("cluster","flow","pending",UUID.randomUUID());
            f.tasks.create(new ValidationTaskStore.Create(sibling,f.comparison,ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN,1000),UUID.randomUUID()));
            var request=new ValidationOwnerRouter.Request("flow",sibling.taskId(),sibling.generation(),1,1,"FULL",UUID.randomUUID(),UUID.randomUUID().toString());
            var accepted=new java.util.concurrent.atomic.AtomicReference<ValidationOwnerRouter.Result>();
            await(()->accepted.get()!=null||f.owners.control("flow",()->accepted.set(f.owners.reserve(request))));
            assertThat(accepted.get().outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var start=ownerControl(f.owners,()->f.owners.original(request,accepted.get().owner()));
            var committed=new java.util.concurrent.atomic.AtomicBoolean();var replyAllowed=new java.util.concurrent.atomic.AtomicBoolean();var installed=new java.util.concurrent.atomic.AtomicBoolean();
            await(()->installed.get()||f.owners.control("flow",()->{
                runs.start(start,new ValidationRunLifecycle.Activation(){
                    public ValidationRunLifecycle.Readiness readiness(){return ValidationRunLifecycle.Readiness.WAITING_FOR_INITIAL_LOAD;}
                    public ValidationRunLifecycle.Execution create(){throw new AssertionError("pending fixture creates no Job");}
                });
                var actors=(Map<?,?>)org.springframework.test.util.ReflectionTestUtils.getField(runs,"runs");
                var actor=actors.get(start.run());
                var lifecycle=(ValidationRunLifecycle)org.springframework.test.util.ReflectionTestUtils.getField(actor,"lifecycle");
                var original=(ValidationControlStore)org.springframework.test.util.ReflectionTestUtils.getField(lifecycle,"control");
                var delayed=(ValidationControlStore)java.lang.reflect.Proxy.newProxyInstance(ValidationControlStore.class.getClassLoader(),new Class<?>[]{ValidationControlStore.class},(proxy,method,args)->{
                    if(method.getName().equals("join")) {
                        if(!committed.get()) { original.join((ValidationControlStore.Run)args[0]);committed.set(true); }
                        if(!replyAllowed.get())throw new io.tapstate.core.common.TapstateException(ValidationError.READ_FAILED,Map.of("table","lost-join-reply"),null);
                    }
                    try{return method.invoke(original,args);}catch(java.lang.reflect.InvocationTargetException failure){throw failure.getCause();}
                });
                org.springframework.test.util.ReflectionTestUtils.setField(lifecycle,"control",delayed);installed.set(true);
            }));
            await(()->committed.get()&&runs.read(start.run()).controlUnknown());
            runs.stop(first.identity());
            await(()->{var actors=(Map<?,?>)org.springframework.test.util.ReflectionTestUtils.getField(runs,"runs");return !actors.containsKey(first.identity());});
            var reservation=ownerControl(f.owners,()->f.owners.take(start));var control=reservation.access().control();
            var original=new ValidationControlStore.Run(start.run(),reservation.countingGeneration(),start,reservation.spec());
            var reference=new ValidationReports.Reference("flow",sibling.taskId(),ValidationMode.FULL,start.run().runId(),sibling.generation(),1);
            replyAllowed.set(true);
            await(()->control.read(start.run().owner(),original).map(value->value.state().terminal()).orElse(false)
                    ||f.configuration.validationReports(()->{}).find(reference).isPresent());
            assertThat(control.read(start.run().owner(),original).orElseThrow().state()).isEqualTo(ValidationRunState.STARTING);
            assertThat(runs.read(start.run()).waiting()).isTrue();
            runs.stop(start.run());await(()->f.resources.snapshot().metadataFrames()==0);
            assertThat(f.member.getJet().getJobs()).isEmpty();
        }
    }

    @Test void closingTheRunRegistryStillReleasesQuotaWhenTheLastUnusedReservationReturns() throws Exception {
        try(var f=new NativeValidationOwnerReservationsIT.Fixture();var runs=new NativeValidationRuns(f.owners,f.resources,f.process,f.timers)) {
            f.tasks.update(new ValidationTaskStore.Update(f.task,1,f.comparison,ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN,1000),UUID.randomUUID()));
            var first=waiting(f,runs,f.task,2,ValidationMethod.FULL_COLUMN);
            var sibling=new ValidationReportAdmission.Task("cluster","flow","unused",UUID.randomUUID());
            f.tasks.create(new ValidationTaskStore.Create(sibling,f.comparison,ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN,1000),UUID.randomUUID()));
            var request=new ValidationOwnerRouter.Request("flow",sibling.taskId(),sibling.generation(),1,1,"FULL",UUID.randomUUID(),UUID.randomUUID().toString());
            var accepted=new java.util.concurrent.atomic.AtomicReference<ValidationOwnerRouter.Result>();
            await(()->accepted.get()!=null||f.owners.control("flow",()->accepted.set(f.owners.reserve(request))));
            assertThat(accepted.get().outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var pending=ownerControl(f.owners,()->f.owners.take(f.owners.original(request,accepted.get().owner())));
            runs.stop(first.identity());
            await(()->{var actors=(Map<?,?>)org.springframework.test.util.ReflectionTestUtils.getField(runs,"runs");return actors.isEmpty();});
            assertThat(f.resources.snapshot().metadataFrames()).isEqualTo(2);
            runs.close();org.springframework.test.util.ReflectionTestUtils.invokeMethod(runs,"tick");
            pending.close();org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(10))
                    .untilAsserted(()->assertThat(f.resources.snapshot().metadataFrames()).isZero());
            assertThat(f.member.getJet().getJobs()).isEmpty();
        }
    }

    private static ValidationControlStore.Run waiting(NativeValidationOwnerReservationsIT.Fixture f,NativeValidationRuns runs,
            ValidationReportAdmission.Task task,long revision,ValidationMethod method)throws Exception{
        var original=ownerControl(f.owners,()->{
            var request=new ValidationOwnerRouter.Request("flow",task.taskId(),task.generation(),revision,1,"FULL",UUID.randomUUID(),UUID.randomUUID().toString());
            var accepted=f.owners.reserve(request);assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var spec=new ValidationRunSpec(f.comparison,ValidationMode.FULL,method);
            var identity=new ValidationRunIdentity(accepted.owner(),task.taskId(),request.run(),ValidationMode.FULL,spec.fingerprint(),1,"rules");
            var start=new ValidationReportAdmission.Start(task,revision,1,request.command().toString(),identity);var reservation=f.owners.take(start);
            var run=new ValidationControlStore.Run(identity,reservation.countingGeneration(),start,spec);
            runs.start(start,new ValidationRunLifecycle.Activation(){public ValidationRunLifecycle.Readiness readiness(){return ValidationRunLifecycle.Readiness.WAITING_FOR_INITIAL_LOAD;}
                public ValidationRunLifecycle.Execution create(){throw new AssertionError("waiting cannot start a Job");}});
            return run;
        });
        await(()->runs.read(original.identity()).waiting());return original;
    }
    private static <T> T ownerControl(NativeValidationOwnerReservations owners,java.util.function.Supplier<T> action)throws Exception{
        var result=new java.util.concurrent.atomic.AtomicReference<T>();
        await(()->result.get()!=null||owners.control("flow",()->result.set(Objects.requireNonNull(action.get()))));
        return result.get();
    }
    private static void await(java.util.function.BooleanSupplier condition)throws Exception{
        long until=System.nanoTime()+java.util.concurrent.TimeUnit.SECONDS.toNanos(15);
        while(!condition.getAsBoolean()&&System.nanoTime()-until<0)Thread.sleep(20);assertThat(condition.getAsBoolean()).isTrue();
    }
}
