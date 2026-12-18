package io.tapstate.app;

import io.tapstate.core.alerting.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.*;
import java.time.*;
import java.util.*;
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

    private static long maxGapMillis(List<Long> nanoStamps){
        long max=0L;
        for(int i=1;i<nanoStamps.size();i++){
            long gap=java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(nanoStamps.get(i)-nanoStamps.get(i-1));
            if(gap>max)max=gap;
        }
        return max;
    }
}
