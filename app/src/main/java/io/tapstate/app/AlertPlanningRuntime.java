package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/** One bounded planner driver in the original business context, independent of convergence and delivery IO. */
final class AlertPlanningRuntime implements AutoCloseable {
    private static final org.slf4j.Logger LOG=org.slf4j.LoggerFactory.getLogger(AlertPlanningRuntime.class);
    private static final long DEFAULT_ACTIVE_DELAY_MILLIS = 1_000L;
    private static final long DEFAULT_MAX_IDLE_DELAY_MILLIS = 5_000L;
    private final AlertNotificationPlanner planner;
    private final long activeDelayMillis;
    private final long maxIdleDelayMillis;
    private final AtomicBoolean closed=new AtomicBoolean();
    private final Object scheduling=new Object();
    private final ScheduledThreadPoolExecutor timer=new ScheduledThreadPoolExecutor(1,task->{return ShutdownAwait.daemon(task,"alert-planning");});
    record Failure(String code,Map<String,Object> parameters) { }
    private final AtomicReference<Failure> failure=new AtomicReference<>();
    private ScheduledFuture<?> next;
    private long idleDelayMillis;
    private boolean scheduled;
    private boolean runningTick;
    private boolean wakeRequested;
    AlertPlanningRuntime(AlertNotificationPlanner planner){this(planner,DEFAULT_ACTIVE_DELAY_MILLIS,DEFAULT_MAX_IDLE_DELAY_MILLIS);}
    AlertPlanningRuntime(AlertNotificationPlanner planner,long activeDelayMillis,long maxIdleDelayMillis){
        this.planner=planner;
        if(activeDelayMillis<1||maxIdleDelayMillis<activeDelayMillis)throw new IllegalArgumentException("invalid planning cadence bounds");
        this.activeDelayMillis=activeDelayMillis;this.maxIdleDelayMillis=maxIdleDelayMillis;this.idleDelayMillis=activeDelayMillis;
        timer.setRemoveOnCancelPolicy(true);
    }
    void start(){synchronized(scheduling){if(!closed.get()&&!scheduled){scheduled=true;idleDelayMillis=activeDelayMillis;next=timer.schedule(this::scheduledTick,0,TimeUnit.MILLISECONDS);}}}
    private void scheduledTick(){
        synchronized(scheduling){if(closed.get())return;next=null;runningTick=true;wakeRequested=false;}
        boolean idle=false;boolean completed=false;
        try{idle=tickIdle();completed=true;}
        finally{
            synchronized(scheduling){
                runningTick=false;
                if(completed&&!closed.get()){
                    long delay;
                    if(wakeRequested){wakeRequested=false;idleDelayMillis=activeDelayMillis;delay=0L;}
                    else if(idle){delay=idleDelayMillis;idleDelayMillis=idleDelayMillis<=maxIdleDelayMillis/2?idleDelayMillis*2:maxIdleDelayMillis;}
                    else{idleDelayMillis=activeDelayMillis;delay=activeDelayMillis;}
                    next=timer.schedule(this::scheduledTick,delay,TimeUnit.MILLISECONDS);
                }
            }
        }
    }
    void wake(){
        synchronized(scheduling){
            if(closed.get()||!scheduled)return;
            idleDelayMillis=activeDelayMillis;
            if(runningTick){wakeRequested=true;return;}
            if(next!=null)next.cancel(false);
            next=timer.schedule(this::scheduledTick,0,TimeUnit.MILLISECONDS);
        }
    }
    void tick(){tickIdle();}
    private boolean tickIdle(){if(closed.get())return false;try{planner.tick();failure.set(null);return planner.lastTickIdle();}catch(TapstateException refused){
        var previous=failure.get();var current=new Failure(refused.code().code(),Map.of("phase","planning"));failure.set(current);
        if(previous==null||!previous.code().equals(current.code()))LOG.warn("Alert planning is degraded [{}]",current.code());
        return false;
    }}
    Failure failure(){return failure.get();}
    @Override public void close(){synchronized(scheduling){if(closed.compareAndSet(false,true)){if(next!=null){next.cancel(false);next=null;}timer.shutdown();}}}
    void awaitStopped(long deadline){ShutdownAwait.executor(timer,deadline);}
}
