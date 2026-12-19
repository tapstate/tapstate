package io.tapstate.app;

import io.tapstate.core.alerting.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.alerting.NotificationChannel;
import io.tapstate.spi.store.*;
import java.net.URI;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

class AlertIdlePollingTest {
    private static final Runnable ACTIVE=()->{};
    private static final AlarmKey.Scope SCOPE=new AlarmKey.Scope("installation","cluster");
    private static AlertStore.Planning plan(long revision,boolean isolated,List<AlertStore.Stored<AlertSchedule.Record>> schedules){
        var host=new AlertStore.Host(SCOPE,new StorageSetupScope("cluster","installation","setup",1),AlertChannelPolicy.Deployment.ON_PREM,ACTIVE);
        return new AlertStore.Planning(new AlertStore.PlanVersion(revision,99),host,List.of(),List.of(),schedules,Map.of(),Map.of(),Map.of(),Set.of(),isolated);
    }
    @Test void onlyTheLiveAuthoringRevisionCanSustainANoDestinationProof(){
        var store=mock(AlertStore.class);when(store.planning()).thenReturn(plan(7,false,List.of()));
        when(store.planningIfConfigurationChanged(7)).thenReturn(Optional.empty(),Optional.of(plan(8,false,List.of())));
        when(store.planningIfConfigurationChanged(8)).thenReturn(Optional.empty());
        var planner=new AlertNotificationPlanner(store,Clock.systemUTC(),"worker",null,ACTIVE);
        planner.tick();planner.tick();planner.tick();planner.tick();
        verify(store,times(1)).planning();verify(store,times(2)).planningIfConfigurationChanged(7);verify(store).planningIfConfigurationChanged(8);
    }
    @Test void isolatedPlanningCannotBecomeAnIdleProof(){
        var store=mock(AlertStore.class);when(store.planning()).thenReturn(plan(1,true,List.of()));
        var planner=new AlertNotificationPlanner(store,Clock.systemUTC(),"worker",null,ACTIVE);
        assertThatThrownBy(planner::tick).isInstanceOf(TapstateException.class);assertThatThrownBy(planner::tick).isInstanceOf(TapstateException.class);
        verify(store,times(2)).planning();verify(store,never()).planningIfConfigurationChanged(anyLong());
    }
    @Test void retainedSchedulesAndFailedRevisionChecksRequireAFullReadAgain(){
        var store=mock(AlertStore.class);var schedule=mock(AlertSchedule.Record.class);when(schedule.retiredAt()).thenReturn(Instant.EPOCH);
        when(store.planning()).thenReturn(plan(1,false,List.of(new AlertStore.Stored<>(1,schedule))),plan(2,false,List.of()),plan(3,false,List.of()));
        var planner=new AlertNotificationPlanner(store,Clock.systemUTC(),"worker",null,ACTIVE);planner.tick();planner.tick();
        when(store.planningIfConfigurationChanged(2)).thenThrow(new TapstateException(IoError.STORE_UNAVAILABLE,Map.of("detail","test"),null));
        assertThatThrownBy(planner::tick).isInstanceOf(TapstateException.class);planner.tick();verify(store,times(3)).planning();
    }
    @Test void anEmptyDeliveryProofResetsPaginationAndClearsAnEarlierFailure(){
        var store=mock(AlertStore.class);var channels=mock(AlertDeliveryRuntime.Channels.class);
        var cursor=new AlertStore.DueCursor(Instant.EPOCH,"business","later");
        when(store.deliveryIntentsEmpty()).thenReturn(false,true,false);
        when(store.dueIntents(any(),isNull(),eq(32))).thenReturn(new AlertStore.DuePage(List.of(),cursor,true));
        try(var runtime=new AlertDeliveryRuntime(store,Clock.systemUTC(),"worker",ACTIVE,channels,a->null)){
            runtime.tick();assertThat(runtime.failure()).isNotNull();runtime.tick();assertThat(runtime.failure()).isNull();runtime.tick();
            verify(store,times(2)).dueIntents(any(),isNull(),eq(32));verify(channels,never()).open(any(),any(),any());
        }
    }
    @Test void aFailedEmptyProbeCannotPresentDeliveryAsHealthy(){
        var store=mock(AlertStore.class);when(store.deliveryIntentsEmpty()).thenThrow(new TapstateException(IoError.STORE_UNAVAILABLE,Map.of("detail","test"),null));
        try(var runtime=new AlertDeliveryRuntime(store,Clock.systemUTC(),"worker",ACTIVE,mock(AlertDeliveryRuntime.Channels.class),a->null)){
            runtime.tick();assertThat(runtime.failure()).isNotNull();verify(store,never()).dueIntents(any(),any(),anyInt());
        }
    }
    @Test void cloudIdlePlanningCachesPlanVersionAndWakesOnAlertFenceOrAuthoringChange(){
        var store=mock(AlertStore.class);
        var host=new AlertStore.Host(SCOPE,new StorageSetupScope("cluster","installation","setup",1),AlertChannelPolicy.Deployment.CLOUD_MANAGED,ACTIVE);
        var v1=new AlertStore.PlanVersion(7,10);
        var v2=new AlertStore.PlanVersion(7,11);
        var plan1=new AlertStore.Planning(v1,host,List.of(),List.of(),List.of(),Map.of(),Map.of(),Map.of(),Set.of(),false);
        var plan2=new AlertStore.Planning(v2,host,List.of(),List.of(),List.of(),Map.of(),Map.of(),Map.of(),Set.of(),false);
        when(store.planning()).thenReturn(plan1,plan2);
        when(store.planningIfVersionChanged(v1)).thenReturn(Optional.empty(),Optional.of(plan2));
        when(store.planningIfVersionChanged(v2)).thenReturn(Optional.empty())
                .thenThrow(new TapstateException(IoError.STORE_UNAVAILABLE,Map.of("detail","test"),null));
        var planner=new AlertNotificationPlanner(store,Clock.systemUTC(),"worker",null,ACTIVE);
        planner.tick();planner.tick();planner.tick();planner.tick();
        assertThatThrownBy(planner::tick).isInstanceOf(TapstateException.class);
        planner.tick();
        verify(store,times(2)).planning();
        verify(store,times(2)).planningIfVersionChanged(v1);
        verify(store,times(2)).planningIfVersionChanged(v2);
        verify(store,never()).planningIfConfigurationChanged(anyLong());
    }
    @Test void onPremWithEnabledSubscriptionUsesVersionedIdleProofWhenNoSchedulesExist(){
        var store=mock(AlertStore.class);
        var host=new AlertStore.Host(SCOPE,new StorageSetupScope("cluster","installation","setup",1),AlertChannelPolicy.Deployment.ON_PREM,ACTIVE);
        var now=Instant.parse("2026-01-01T00:00:00Z");
        var receiverId=new AlertConfiguration.Identity(AlertConfiguration.Kind.RECEIVER,SCOPE,"receiver-a","11111111-1111-4111-8111-111111111111");
        var routeId=new AlertConfiguration.Identity(AlertConfiguration.Kind.SUBSCRIPTION,SCOPE,"route-a","22222222-2222-4222-8222-222222222222");
        var route=new AlertConfiguration.Subscription(AlertConfiguration.Header.create(routeId,AlertChannelPolicy.Deployment.ON_PREM,now,"operator"),
                "Route",new AlertConfiguration.Match(new AlertConfiguration.Resources(Set.of("pipeline"),true,Set.of()),Set.of(),Set.of()),
                true,List.of(new AlertConfiguration.RouteChannel("email",List.of(receiverId),MessageSettings.empty())),
                Set.of(AlertConfiguration.GroupBy.RESOURCE),
                new AlertGroupingClock.Policy(Duration.ZERO,Duration.ofSeconds(1),Duration.ofHours(1)),List.of());
        var version=new AlertStore.PlanVersion(3,5);
        var plan=new AlertStore.Planning(version,host,List.of(route),List.of(),List.of(),Map.of(),Map.of(),Map.of(),Set.of(),false);
        when(store.planning()).thenReturn(plan);
        when(store.planningIfVersionChanged(version)).thenReturn(Optional.empty());
        var planner=new AlertNotificationPlanner(store,Clock.systemUTC(),"worker",null,ACTIVE);
        planner.tick();planner.tick();planner.tick();
        verify(store,times(1)).planning();
        verify(store,times(2)).planningIfVersionChanged(version);
        verify(store,never()).planningIfConfigurationChanged(anyLong());
    }
    @Test void idlePlanningAndDeliveryRuntimesBackOffAndWakeImmediately()throws Exception{
        var host=new AlertStore.Host(SCOPE,new StorageSetupScope("cluster","installation","setup",1),AlertChannelPolicy.Deployment.CLOUD_MANAGED,ACTIVE);
        var version=new AlertStore.PlanVersion(1,1);
        var idlePlan=new AlertStore.Planning(version,host,List.of(),List.of(),List.of(),Map.of(),Map.of(),Map.of(),Set.of(),false);
        var planTimes=new java.util.concurrent.CopyOnWriteArrayList<Long>();
        var planWakeLatch=new java.util.concurrent.atomic.AtomicReference<java.util.concurrent.CountDownLatch>();
        var planStore=mock(AlertStore.class);
        when(planStore.planning()).thenReturn(idlePlan);
        when(planStore.planningIfVersionChanged(version)).thenAnswer(call->{
            planTimes.add(System.nanoTime());
            var latch=planWakeLatch.get();
            if(latch!=null)latch.countDown();
            return Optional.empty();
        });

        var deliveryTimes=new java.util.concurrent.CopyOnWriteArrayList<Long>();
        var deliveryWakeLatch=new java.util.concurrent.atomic.AtomicReference<java.util.concurrent.CountDownLatch>();
        var deliveryStore=mock(AlertStore.class);
        when(deliveryStore.deliveryIntentsEmpty()).thenAnswer(call->{
            deliveryTimes.add(System.nanoTime());
            var latch=deliveryWakeLatch.get();
            if(latch!=null)latch.countDown();
            return true;
        });

        var planner=new AlertNotificationPlanner(planStore,Clock.systemUTC(),"worker",null,ACTIVE);
        var cadence=new AdaptiveIdleScheduler.Cadence(25L,200L);
        try(var planning=new AlertPlanningRuntime(planner,cadence);
                var delivery=new AlertDeliveryRuntime(deliveryStore,Clock.systemUTC(),"worker",ACTIVE,mock(AlertDeliveryRuntime.Channels.class),a->null,cadence)){
            planning.start();delivery.start();
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(4)).untilAsserted(()->{
                assertThat(maxGapMillis(planTimes)).isGreaterThanOrEqualTo(90L);
                assertThat(maxGapMillis(deliveryTimes)).isGreaterThanOrEqualTo(90L);
            });

            var planWoken=new java.util.concurrent.CountDownLatch(1);
            var deliveryWoken=new java.util.concurrent.CountDownLatch(1);
            planWakeLatch.set(planWoken);deliveryWakeLatch.set(deliveryWoken);
            planning.wake();delivery.wake();
            assertThat(planWoken.await(180,java.util.concurrent.TimeUnit.MILLISECONDS)).isTrue();
            assertThat(deliveryWoken.await(180,java.util.concurrent.TimeUnit.MILLISECONDS)).isTrue();
            planning.close();delivery.close();
            planning.awaitStopped(System.nanoTime()+Duration.ofSeconds(2).toNanos());
            delivery.awaitStopped(System.nanoTime()+Duration.ofSeconds(2).toNanos());
        }
    }

    @Test void adaptiveIdleSchedulerCoversBoundsActiveResetWakeInFlightAndClose()throws Exception{
        assertThatThrownBy(()->new AdaptiveIdleScheduler.Cadence(0L,100L)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->new AdaptiveIdleScheduler.Cadence(100L,50L)).isInstanceOf(IllegalArgumentException.class);

        var count=new java.util.concurrent.atomic.AtomicInteger();
        var secondEntered=new java.util.concurrent.CountDownLatch(1);
        var secondRelease=new java.util.concurrent.CountDownLatch(1);
        var thirdRan=new java.util.concurrent.CountDownLatch(1);
        try(var scheduler=new AdaptiveIdleScheduler("test-idle",new AdaptiveIdleScheduler.Cadence(25L,100L),()->{
            int n=count.incrementAndGet();
            if(n==1)return false;
            if(n==2){
                secondEntered.countDown();
                try{if(!secondRelease.await(2,java.util.concurrent.TimeUnit.SECONDS))throw new AssertionError("blocked tick not released");}
                catch(InterruptedException e){Thread.currentThread().interrupt();return false;}
                return true;
            }
            thirdRan.countDown();
            return true;
        })){
            scheduler.wake();
            scheduler.start();
            scheduler.start();
            assertThat(secondEntered.await(2,java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            scheduler.wake();
            secondRelease.countDown();
            assertThat(thirdRan.await(1,java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            scheduler.close();
            scheduler.close();
            scheduler.start();
            scheduler.wake();
            assertThat(scheduler.isClosed()).isTrue();
            scheduler.awaitStopped(System.nanoTime()+Duration.ofSeconds(2).toNanos());
        }
    }

    @Test void planningAndDeliveryRuntimesCoverFailureDirectTickClosedAndCommitCallbacks(){
        var store=mock(AlertStore.class);
        var host=new AlertStore.Host(SCOPE,new StorageSetupScope("cluster","installation","setup",1),AlertChannelPolicy.Deployment.ON_PREM,ACTIVE);
        var version=new AlertStore.PlanVersion(2,3);
        var emptyPlan=new AlertStore.Planning(version,host,List.of(),List.of(),List.of(),Map.of(),Map.of(),Map.of(),Set.of(),false);
        when(store.planning()).thenReturn(emptyPlan);
        when(store.planningIfVersionChanged(version)).thenCallRealMethod();
        assertThat(store.planningIfVersionChanged(version)).contains(emptyPlan);

        var failingPlanner=mock(AlertNotificationPlanner.class);
        doThrow(new TapstateException(IoError.STORE_UNAVAILABLE,Map.of(),null))
                .doThrow(new TapstateException(IoError.STORE_UNAVAILABLE,Map.of(),null))
                .doThrow(new TapstateException(IoError.DOCUMENT_UNREADABLE,Map.of(),null))
                .doNothing()
                .when(failingPlanner).tick();
        when(failingPlanner.lastTickIdle()).thenReturn(false);
        var runtime=new AlertPlanningRuntime(failingPlanner);
        runtime.tick();
        assertThat(runtime.failure()).isNotNull();
        runtime.tick();
        runtime.tick();
        assertThat(runtime.failure().code()).isEqualTo(IoError.DOCUMENT_UNREADABLE.code());
        runtime.tick();
        assertThat(runtime.failure()).isNull();
        runtime.close();
        runtime.tick();

        var deliveryStore=mock(AlertStore.class);
        when(deliveryStore.deliveryIntentsEmpty()).thenReturn(false);
        when(deliveryStore.dueIntents(any(),isNull(),eq(32))).thenReturn(new AlertStore.DuePage(List.of(),null,false));
        var delivery=new AlertDeliveryRuntime(deliveryStore,Clock.systemUTC(),"worker",ACTIVE,mock(AlertDeliveryRuntime.Channels.class),a->null);
        delivery.tick();
        assertThat(delivery.failure()).isNull();
        delivery.close();
        delivery.tick();
        assertThat(delivery.supportsForManagement(mock(AlertIntent.Frozen.class))).isFalse();
    }

    @Test void deliveryRuntimeCoversDispatchAdmissionLimitsPendingConflictAndPauseBranches()throws Exception{
        var now=Instant.parse("2026-01-01T00:00:00Z");
        var ruleId=new AlertConfiguration.Identity(AlertConfiguration.Kind.RULE,SCOPE,"rule-1","11111111-1111-4111-8111-111111111111");
        var stopped=intentRecord(now,ruleId,"email","1",true,now);
        var noNext=intentRecord(now,ruleId,"email","2",false,null);
        var unavailRow=intentRecord(now,ruleId,"email","3",false,now);
        var unsupRow=intentRecord(now,ruleId,"email","4",false,now);
        var email1=intentRecord(now,ruleId,"email","5",false,now);
        var email2=intentRecord(now,ruleId,"email","6",false,now);
        var email3=intentRecord(now,ruleId,"email","7",false,now);
        var web1=intentRecord(now,ruleId,"webhook","8",false,now);
        var web2=intentRecord(now,ruleId,"webhook","9",false,now);
        var pager1=intentRecord(now,ruleId,"pager","10",false,now);
        var cursor=new AlertStore.DueCursor(now,"business","next");

        var records=new ConcurrentHashMap<AlertIntent.Identity,AlertStore.Stored<AlertIntent.Record>>();
        for(var rec:List.of(email1,email2,web1,web2)){
            records.put(rec.frozen().identity(),new AlertStore.Stored<>(1L,rec));
        }
        var rejectResult=new AtomicBoolean(true);
        var resultCommits=new AtomicInteger();
        var store=mock(AlertStore.class);
        when(store.deliveryIntentsEmpty()).thenReturn(false);
        when(store.unavailableRule(any(),any())).thenReturn(Optional.empty());
        when(store.unavailableRule(eq(unavailRow.frozen()),any()))
                .thenReturn(Optional.of(new AlertStore.RuleCapability("rule-1","source.connection-failed",AlarmTypeCatalog.Availability.UNKNOWN_TYPE,1,null,1)));
        when(store.intent(any(),isNull())).thenAnswer(call->Optional.ofNullable(records.get(call.getArgument(0))));
        when(store.commit(any())).thenAnswer(call->{
            var commit=(AlertStore.Commit)call.getArgument(0);
            if(commit.kind()==AlertStore.CommitKind.RESULT){
                resultCommits.incrementAndGet();
                if(rejectResult.get())return AlertStore.Outcome.CONFLICT;
            }
            for(var change:commit.intents()){
                long rev=change.before()==null?1L:change.before().revision()+1L;
                records.put(change.after().frozen().identity(),new AlertStore.Stored<>(rev,change.after()));
            }
            return AlertStore.Outcome.STAGED;
        });

        var channels=mock(AlertDeliveryRuntime.Channels.class);
        when(channels.supports(any())).thenReturn(true);
        when(channels.supports(unsupRow.frozen())).thenReturn(false);
        var enteredPrepare=new CountDownLatch(4);
        var releasePrepare=new CountDownLatch(1);
        var blocked=new AtomicBoolean(true);
        when(channels.prepare(any())).thenAnswer(call->{
            if(blocked.get()){
                enteredPrepare.countDown();
                if(!releasePrepare.await(3,TimeUnit.SECONDS))throw new AssertionError("prepare latch timed out");
            }
            return new NotificationChannel.Result(DeliveryEvidence.Outcome.ACCEPTED,NotificationChannel.Action.STOP,null,NotificationChannel.Phase.FINAL_RESPONSE,250,"ok");
        });

        try(var runtime=new AlertDeliveryRuntime(store,Clock.fixed(now,ZoneOffset.UTC),"worker",ACTIVE,channels,a->null)){
            // Unavailable rule marks paused
            when(store.dueIntents(any(),any(),eq(32))).thenReturn(new AlertStore.DuePage(List.of(new AlertStore.Stored<>(1L,unavailRow)),null,false));
            runtime.tick();
            assertThat(runtime.failure()).isNotNull();

            // Unsupported channel marks paused
            when(store.dueIntents(any(),any(),eq(32))).thenReturn(new AlertStore.DuePage(List.of(new AlertStore.Stored<>(1L,unsupRow)),null,false));
            runtime.tick();
            assertThat(runtime.failure()).isNotNull();

            // Settled row + null nextAttemptAt clear paused and skip dispatch
            when(store.dueIntents(any(),any(),eq(32))).thenReturn(new AlertStore.DuePage(List.of(
                    new AlertStore.Stored<>(1L,stopped),new AlertStore.Stored<>(1L,noNext)),null,false));
            runtime.tick();
            assertThat(runtime.failure()).isNull();

            // 2 emails (3rd blocked by per-channel cap) + 2 webhooks + 5th pager (blocked by global cap 4)
            when(store.dueIntents(any(),any(),eq(32))).thenReturn(new AlertStore.DuePage(List.of(
                    new AlertStore.Stored<>(1L,email1),new AlertStore.Stored<>(1L,email2),new AlertStore.Stored<>(1L,email3),
                    new AlertStore.Stored<>(1L,web1),new AlertStore.Stored<>(1L,web2),new AlertStore.Stored<>(1L,pager1)),cursor,false));
            runtime.tick();
            assertThat(enteredPrepare.await(3,TimeUnit.SECONDS)).isTrue();
            assertThat(runtime.occupied()).isEqualTo(4);

            // Second tick hits running.contains(key) while in flight
            runtime.tick();
            assertThat(runtime.failure()).isNull();

            // Release workers: commit(RESULT) returns CONFLICT 3x per worker so pending retains items
            blocked.set(false);
            releasePrepare.countDown();
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(3))
                    .untilAsserted(()->assertThat(resultCommits.get()).isGreaterThanOrEqualTo(12));
            when(store.dueIntents(any(),any(),eq(32))).thenReturn(new AlertStore.DuePage(List.of(new AlertStore.Stored<>(1L,email1)),null,false));
            runtime.tick();
            assertThat(runtime.occupied()).isEqualTo(4);

            // Now allow RESULT commits to succeed and drain pending via tick()
            rejectResult.set(false);
            when(store.dueIntents(any(),any(),eq(32))).thenReturn(new AlertStore.DuePage(List.of(),null,false));
            runtime.tick();
            assertThat(runtime.occupied()).isZero();

            runtime.close();
            runtime.awaitStopped(System.nanoTime()+Duration.ofSeconds(2).toNanos());
        }finally{
            blocked.set(false);
            releasePrepare.countDown();
        }
    }

    @Test void plannerCoversAcceptCallbacksSeedingAdvanceRetriesConflictsAndIdleRoutes(){
        var now=Instant.parse("2026-01-01T00:00:00Z");
        var clock=Clock.fixed(now,ZoneOffset.UTC);
        var host=new AlertStore.Host(SCOPE,new StorageSetupScope("cluster","installation","setup",1),AlertChannelPolicy.Deployment.ON_PREM,ACTIVE);
        var ruleId=new AlertConfiguration.Identity(AlertConfiguration.Kind.RULE,SCOPE,"rule-a","11111111-1111-4111-8111-111111111111");
        var receiverId=new AlertConfiguration.Identity(AlertConfiguration.Kind.RECEIVER,SCOPE,"receiver-a","22222222-2222-4222-8222-222222222222");
        var routeId=new AlertConfiguration.Identity(AlertConfiguration.Kind.SUBSCRIPTION,SCOPE,"route-a","33333333-3333-4333-8333-333333333333");
        var resource=new AlarmKey.Resource("source","orders","inc-1");
        var alarmKey=new AlarmKey(SCOPE,resource,"source.connection-failed",ruleId.incarnation());
        var resources=new AlertConfiguration.Resources(Set.of("source"),false,Set.of(resource));
        var ruleDef=new AlertConfiguration.Rule(AlertConfiguration.Header.create(ruleId,AlertChannelPolicy.Deployment.ON_PREM,now,"operator"),
                "Conn","source.connection-failed",1,resources,Map.of(),null,true,null).validated(BuiltinAlarmTypes.catalog());
        var email=new AlertReceiver.Email("smtp.example.test",465,AlertReceiver.Encryption.IMPLICIT_TLS,AlertReceiver.Authentication.NONE,null,"alerts@example.test",List.of("a@example.test"),AlertReceiver.Trust.SYSTEM);
        var receiver=new AlertReceiver(AlertConfiguration.Header.create(receiverId,AlertChannelPolicy.Deployment.ON_PREM,now,"operator"),"Mail",true,1,email,null);
        var route=new AlertConfiguration.Subscription(AlertConfiguration.Header.create(routeId,AlertChannelPolicy.Deployment.ON_PREM,now,"operator"),
                "Route",new AlertConfiguration.Match(resources,Set.of(),Set.of()),true,
                List.of(new AlertConfiguration.RouteChannel("email",List.of(receiverId),MessageSettings.empty())),
                Set.of(AlertConfiguration.GroupBy.TYPE),new AlertGroupingClock.Policy(Duration.ZERO,Duration.ofSeconds(1),Duration.ofHours(1)),List.of());
        var retiredRoute=new AlertConfiguration.Subscription(AlertConfiguration.Header.create(
                new AlertConfiguration.Identity(AlertConfiguration.Kind.SUBSCRIPTION,SCOPE,"route-retired","44444444-4444-4444-8444-444444444444"),
                AlertChannelPolicy.Deployment.ON_PREM,now,"operator").retire(now,"operator"),
                "Retired",new AlertConfiguration.Match(resources,Set.of(),Set.of()),true,
                List.of(new AlertConfiguration.RouteChannel("email",List.of(receiverId),MessageSettings.empty())),
                Set.of(),new AlertGroupingClock.Policy(Duration.ZERO,Duration.ofSeconds(1),Duration.ofHours(1)),List.of());
        var disabledRoute=new AlertConfiguration.Subscription(AlertConfiguration.Header.create(
                new AlertConfiguration.Identity(AlertConfiguration.Kind.SUBSCRIPTION,SCOPE,"route-disabled","55555555-5555-4555-8555-555555555555"),
                AlertChannelPolicy.Deployment.ON_PREM,now,"operator"),
                "Disabled",new AlertConfiguration.Match(resources,Set.of(),Set.of()),false,
                List.of(new AlertConfiguration.RouteChannel("email",List.of(receiverId),MessageSettings.empty())),
                Set.of(),new AlertGroupingClock.Policy(Duration.ZERO,Duration.ofSeconds(1),Duration.ofHours(1)),List.of());

        var evalRule=new AlertRule(alarmKey,1,1,"producer-a",Duration.ZERO,Duration.ZERO,Duration.ofSeconds(30),Duration.ofSeconds(30));
        var badSnap=AlertLifecycle.evaluate(AlertSnapshot.initial(evalRule),new AlertSignal(alarmKey,1,1,"producer-a",1,now,AlertSignal.Condition.BAD,AlarmSeverity.MAJOR),now).snapshot();
        var member=new AlertIntent.Member(evalRule,1,ruleId,1);
        var episode=new AlertStateRecord.Episode(evalRule,badSnap.episode(),AlertIntent.Policy.capture(AlertRetentionPolicy.defaults(AlertChannelPolicy.Deployment.ON_PREM)),AlertStateRecord.Diagnostics.empty(true),false);
        var firingHead=new AlertStateRecord.Head(badSnap,AlertChannelPolicy.Deployment.ON_PREM,AlertOwnership.unclaimed(),null,false,episode,member);
        var target=AlertTargetIdentity.domains(SCOPE,email).keySet().iterator().next();
        var scheduleWakes=new AtomicInteger();
        var intentWakes=new AtomicInteger();
        var store=mock(AlertStore.class);
        var version=new AlertStore.PlanVersion(5,9);

        // accept(): STAGED + schedules fires onScheduleCommitted; CONFLICT does not; no-schedules does not
        var planWithSub=new AlertStore.Planning(version,host,List.of(ruleDef,receiver,route),List.of(),List.of(),Map.of(),Map.of(),Map.of(),Set.of(),false);
        when(store.planning()).thenReturn(planWithSub);
        var acceptCaptor=org.mockito.ArgumentCaptor.forClass(AlertStore.Commit.class);
        when(store.commit(any())).thenReturn(AlertStore.Outcome.STAGED,AlertStore.Outcome.CONFLICT,AlertStore.Outcome.STAGED);
        var planner=new AlertNotificationPlanner(store,clock,"worker",null,ACTIVE);
        planner.onWorkCommitted(scheduleWakes::incrementAndGet,intentWakes::incrementAndGet);
        var stateCommit=new AlertStore.Commit(AlertStore.CommitKind.STATE_AND_PLAN,
                new AlertStore.StateChange(0,null,firingHead,List.of(),null),List.of(),List.of());
        assertThat(planner.accept(stateCommit)).isEqualTo(AlertStore.Outcome.STAGED);
        verify(store,times(1)).commit(acceptCaptor.capture());
        var dueRoot=acceptCaptor.getValue().schedules().getFirst().after();
        var rootKey=dueRoot.key();
        var ownedRoot=new AlertSchedule.Record(rootKey,dueRoot.route(),dueRoot.retention(),dueRoot.createdAt(),
                new AlertOwnership(1,"other",now.plusSeconds(60)),dueRoot.grouping(),dueRoot.clock(),0,
                dueRoot.pending(),null,null,List.of(),List.of(),null,false,dueRoot.members());
        var retiredKey=new AlertSchedule.Key(SCOPE,AlertSchedule.SubjectKind.GROUP,"group-retired","root",routeId.id(),routeId.incarnation(),"email",receiverId.incarnation(),target);
        var retiredRoot=new AlertSchedule.Record(retiredKey,new AlertIntent.ConfiguredRoute(routeId,1),episode.policy(),now,AlertOwnership.unclaimed(),
                route.grouping(),AlertGroupingClock.empty(),0,List.of(),null,null,List.of(),List.of(),now,true,List.of());
        var delivery=new DeliveryKey(DeliveryKey.NotificationRound.forEpisode(alarmKey,1,routeId.id(),routeId.incarnation(),DeliveryKey.Kind.FAULT,1),"email",receiverId.incarnation(),target);
        var batchKey=AlertSchedule.Key.forDelivery(AlertSchedule.SubjectKind.GROUP,delivery);
        var batchClock=AlertGroupingClock.empty().changed(now).planned(new AlertGroupingClock.Candidate(AlertGroupingClock.Reason.CHANGE,1,now),now);
        var batchSchedule=new AlertSchedule.Record(batchKey,new AlertIntent.ConfiguredRoute(routeId,1),episode.policy(),now,AlertOwnership.unclaimed(),
                route.grouping(),batchClock,1,List.of(),new AlertSchedule.Batch(delivery,1,List.of(member)),null,List.of(),List.of(),null,false,List.of(member));

        assertThat(scheduleWakes).hasValue(1);
        assertThat(planner.accept(stateCommit)).isEqualTo(AlertStore.Outcome.CONFLICT);
        assertThat(scheduleWakes).hasValue(1);
        when(store.planning()).thenReturn(new AlertStore.Planning(version,host,List.of(ruleDef),List.of(),List.of(),Map.of(),Map.of(),Map.of(),Set.of(),false));
        assertThat(planner.accept(stateCommit)).isEqualTo(AlertStore.Outcome.STAGED);
        assertThat(scheduleWakes).hasValue(1);

        // tick(): seedAndReload STAGED + batch/retired filtered + owned skipped + due STAGED fires onIntentCommitted
        var planSeeding=new AlertStore.Planning(version,host,List.of(ruleDef,receiver,route),
                List.of(new AlertStore.Stored<>(1L,firingHead)),List.of(),Map.of(),Map.of(member.episodeMember(),episode),Map.of(),Set.of(),false);
        var planOwned=new AlertStore.Planning(version,host,List.of(ruleDef,receiver,route),
                List.of(new AlertStore.Stored<>(1L,firingHead)),
                List.of(new AlertStore.Stored<>(1L,batchSchedule),new AlertStore.Stored<>(1L,retiredRoot),new AlertStore.Stored<>(1L,ownedRoot)),
                Map.of(),Map.of(member.episodeMember(),episode),Map.of(),Set.of(),false);
        var planDiscovered=new AlertStore.Planning(version,host,List.of(ruleDef,receiver,route),
                List.of(new AlertStore.Stored<>(1L,firingHead)),
                List.of(new AlertStore.Stored<>(1L,batchSchedule),new AlertStore.Stored<>(1L,retiredRoot),new AlertStore.Stored<>(1L,dueRoot)),
                Map.of(),Map.of(member.episodeMember(),episode),Map.of(),Set.of(),false);
        when(store.planning()).thenReturn(planOwned);
        when(store.commit(any())).thenReturn(AlertStore.Outcome.UNCHANGED);
        planner.tick();

        when(store.planning()).thenReturn(planSeeding,planDiscovered);
        when(store.commit(any())).thenReturn(AlertStore.Outcome.STAGED,AlertStore.Outcome.STAGED);
        planner.tick();
        assertThat(scheduleWakes).hasValue(2);
        assertThat(intentWakes).hasValue(1);

        // tick(): seedAndReload UNCHANGED, advance UNCHANGED -> no extra wakes; unavailable rule held -> throws
        var cap=new AlertStore.RuleCapability(ruleId.id(),"source.connection-failed",AlarmTypeCatalog.Availability.UNKNOWN_TYPE,1,null,1);
        var planHeld=new AlertStore.Planning(version,host,List.of(ruleDef,receiver,route),
                List.of(new AlertStore.Stored<>(1L,firingHead)),List.of(new AlertStore.Stored<>(1L,dueRoot)),
                Map.of(),Map.of(member.episodeMember(),episode),Map.of(),Set.of(),false,Map.of(ruleId.id(),cap));
        var planIdleUnavailable=new AlertStore.Planning(version,host,List.of(ruleDef,receiver,route),
                List.of(),List.of(),Map.of(),Map.of(),Map.of(),Set.of(),false,Map.of("other-rule",cap));
        when(store.planning()).thenReturn(planSeeding,planDiscovered);
        when(store.commit(any())).thenReturn(AlertStore.Outcome.UNCHANGED,AlertStore.Outcome.UNCHANGED);
        planner.tick();
        assertThat(scheduleWakes).hasValue(2);
        assertThat(intentWakes).hasValue(1);

        when(store.planning()).thenReturn(planHeld);
        assertThatThrownBy(planner::tick).isInstanceOf(TapstateException.class);
        when(store.planning()).thenReturn(planIdleUnavailable);
        assertThatThrownBy(planner::tick).isInstanceOf(TapstateException.class);

        // advanceKeyWithRetries: CONFLICT then missing row on reload returns cleanly; 3 CONFLICTs throws COMMAND_CONFLICT
        var planEmpty=new AlertStore.Planning(version,host,List.of(),List.of(),List.of(),Map.of(),Map.of(),Map.of(),Set.of(),false);
        when(store.planning()).thenReturn(planDiscovered,planEmpty);
        when(store.commit(any())).thenReturn(AlertStore.Outcome.CONFLICT);
        planner.tick();
        when(store.planning()).thenReturn(planDiscovered);
        when(store.commit(any())).thenReturn(AlertStore.Outcome.CONFLICT);
        assertThatThrownBy(planner::tick).isInstanceOfSatisfying(TapstateException.class,
                ex->assertThat(ex.code()).isEqualTo(AlertError.COMMAND_CONFLICT));

        // recordIdleState branches: non-empty intents stays uncached; retired+disabled ON_PREM routes allow noDestinationRevision
        var intentRow=intentRecord(now,ruleId,"email","11",false,now);
        var planWithIntent=new AlertStore.Planning(version,host,List.of(),List.of(),List.of(),
                Map.of(delivery,new AlertStore.Stored<>(1L,intentRow)),Map.of(),Map.of(),Set.of(),false);
        when(store.planning()).thenReturn(planWithIntent);
        planner.tick();
        assertThat(planner.lastTickIdle()).isFalse();

        var planInactiveRoutes=new AlertStore.Planning(version,host,List.of(retiredRoute,disabledRoute),
                List.of(),List.of(),Map.of(),Map.of(),Map.of(),Set.of(),false);
        when(store.planning()).thenReturn(planInactiveRoutes);
        when(store.planningIfConfigurationChanged(5L)).thenReturn(Optional.empty());
        planner.tick();
        assertThat(planner.lastTickIdle()).isTrue();
        planner.tick();
        assertThat(planner.lastTickIdle()).isTrue();
        verify(store).planningIfConfigurationChanged(5L);
    }

    private static AlertIntent.Record intentRecord(Instant now,AlertConfiguration.Identity ruleId,String channelType,
            String deliverySuffix,boolean stopped,Instant nextAttemptAt){
        var receiverId=new AlertConfiguration.Identity(AlertConfiguration.Kind.RECEIVER,SCOPE,"receiver-"+channelType,"22222222-2222-4222-8222-222222222222");
        var routeId=new AlertConfiguration.Identity(AlertConfiguration.Kind.SUBSCRIPTION,SCOPE,"route-"+channelType,"33333333-3333-4333-8333-333333333333");
        AlertReceiver.Transport transport=switch(channelType){
            case "email"->new AlertReceiver.Email("smtp.example.test",465,AlertReceiver.Encryption.IMPLICIT_TLS,AlertReceiver.Authentication.NONE,null,"alerts@example.test",List.of("a@example.test"),AlertReceiver.Trust.SYSTEM);
            case "webhook"->AlertReceiver.Webhook.fromEndpoint(URI.create("https://hooks.example.test/"+deliverySuffix),AlertReceiver.Authentication.NONE,null,AlertReceiver.Trust.SYSTEM);
            default->AlertReceiver.HttpsJson.fromEndpoint(channelType,1,URI.create("https://pager.example.test/"+deliverySuffix),AlertReceiver.Authentication.NONE,null,AlertReceiver.Trust.SYSTEM,Map.of());
        };
        String targetId=channelType.equals("email")
                ?AlertTargetIdentity.domains(SCOPE,transport).keySet().iterator().next()
                :AlertReceiver.httpsTargetId(transport);
        var resource=new AlarmKey.Resource("source","orders","inc-1");
        var alarmKey=new AlarmKey(SCOPE,resource,"source.connection-failed",ruleId.incarnation());
        var round=DeliveryKey.NotificationRound.forEpisode(alarmKey,1,routeId.id(),routeId.incarnation(),DeliveryKey.Kind.FAULT,Integer.parseInt(deliverySuffix));
        var dKey=new DeliveryKey(round,channelType,receiverId.incarnation(),targetId);
        var route=new AlertIntent.ConfiguredRoute(routeId,1);
        var creds=channelType.equals("email")?null:AlertReceiver.CredentialReference.create(receiverId,AlertReceiver.authenticationIdentity(transport));
        var target=new AlertIntent.ReceiverTarget(receiverId,1,transport,creds);
        var eval=new AlertRule(alarmKey,1,1,"producer-a",Duration.ZERO,Duration.ZERO,Duration.ofSeconds(30),Duration.ofSeconds(30));
        var member=new AlertIntent.Member(eval,1,ruleId,1);
        var payload=new AlertIntent.Payload("{\"ok\":true}".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        var contentType=channelType.equals("email")?"message/rfc822":"application/json";
        var content=new AlertIntent.Content(contentType,payload.sha256(),new AlertIntent.Template("fixed-alert",1,1,"en",MessageSettings.empty()),false);
        var retry=channelType.equals("email")?ChannelRetryPolicy.emailDefaults():ChannelRetryPolicy.webhookDefaults();
        var retention=AlertIntent.Policy.capture(AlertRetentionPolicy.defaults(AlertChannelPolicy.Deployment.ON_PREM));
        var frozen=new AlertIntent.Frozen(new AlertIntent.Business(dKey),new AlertChannelPolicy.Capability(channelType,1,AlertChannelPolicy.Family.OP_EXTERNAL),
                route,target,content,List.of(member),retry,retention,now,now.plus(retry.maximumAge()));
        var dr=DeliveryRetention.begin(retention.value(),DeliveryRetention.Kind.OP_EXTERNAL,now,frozen.deadline());
        var state=new AlertIntent.State(AlertOwnership.unclaimed(),0,stopped,stopped?AlertIntent.StopReason.CANCELLED:null,
                stopped?null:nextAttemptAt,0,List.of(),DeliveryEvidence.Outcome.NOT_ATTEMPTED,
                AlertIntent.Retained.capture(stopped?dr.stop(now,now):dr),payload,null,null,null,null);
        return new AlertIntent.Record(frozen,state);
    }

    private static long maxGapMillis(List<Long> nanoStamps){
        long max=0L;
        for(int i=1;i<nanoStamps.size();i++){
            long gap=java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(nanoStamps.get(i)-nanoStamps.get(i-1));
            if(gap>max)max=gap;
        }
        return max;
    }
}
