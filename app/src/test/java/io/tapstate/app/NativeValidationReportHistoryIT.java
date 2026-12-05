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
                assertThat(faultRule.success(success3)).isEqualTo(AlertEvaluationHost.Result.ACCEPTED);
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
            }
        }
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
            return accept(input,null,null);
        }

        AlertEvaluationHost.Result success(io.tapstate.adapters.mongostore.MongoConfigurationDomain.ValidationSuccessCompletion receipt){
            var start=receipt.original();
            var input=new AlertInput.Validation(clock.instant(),head().validationFault().task(),null,start.run().runId(),
                    receipt.completedAt(),start.sequence(),true);
            return accept(input,start,receipt.completedAt());
        }

        private AlertEvaluationHost.Result accept(AlertInput.Validation input,ValidationReportAdmission.Start start,Instant completedAt){
            var proof=new AlertStore.ValidationEvaluation(input,start,completedAt);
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
