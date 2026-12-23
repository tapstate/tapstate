package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.engine.validation.ValidationLocalBudget;
import io.tapstate.runtime.probe.ValidationOperation;
import io.tapstate.spi.store.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/** Future FULL occurrences only. Discovery, observation loss and process restart never resume an old run. */
final class NativeValidationScheduler implements AutoCloseable {
    private static final int MAX_TASKS=128;
    // Only an on-time occurrence may enter preparation. Its admission deadline remains
    // anchored to the planned instant, even across owner routing and transaction retries.
    private static final Duration LATENESS = Duration.ofSeconds(5);
    static final Duration ADMISSION_WINDOW = Duration.ofSeconds(30);
    private record Key(String pipeline,String task){}
    private static final class Entry {
        final ValidationReportAdmission.Task task;final long revision;final ValidationSchedule schedule;Instant next;boolean pending;
        Entry(ValidationTaskStore.Snapshot saved,Instant next){task=saved.task();revision=saved.revision();schedule=saved.settings().full().schedule();this.next=next;}
    }
    private record Due(Entry entry,Instant at,UUID command){}
    private record Triggered(ValidationOperation operation, ValidationOwner previous) {}
    private final MongoConfigurationDomain configuration;private final ValidationMemberResources.Member resources;private final ValidationMemberResources process;
    private final Supplier<NativeValidationStartCoordinator> coordinators;private final MemoryValidationSchedules observations;private final Clock clock;
    private final ValidationSchedule.Calculator calculator;private final Runnable active;
    private final java.util.function.LongSupplier nanoTime;
    private final NativeValidationAlertFacts alertFacts;
    private final Map<Key,Entry> entries=new LinkedHashMap<>();private final AtomicBoolean discovering=new AtomicBoolean();
    private ScheduledFuture<?> polling;
    private ThreadPoolExecutor starts;
    private ThreadPoolExecutor preparations;
    private NativeValidationStartCoordinator coordinator;private MemoryValidationSchedules.Writer writer;private ValidationScheduleObservations.Origin origin;
    private String pipeline,afterPipeline,afterTask;private volatile boolean closed;private boolean started;private Instant highWater;private volatile long nextDiscovery;
    private Long scanRevision, completedRevision;
    private boolean scanFailed, capacityDeferred;
    NativeValidationScheduler(MongoConfigurationDomain configuration,ValidationMemberResources.Member resources,ValidationMemberResources process,
            Supplier<NativeValidationStartCoordinator> coordinators,MemoryValidationSchedules observations,Clock clock,ValidationSchedule.Calculator calculator,Runnable active){
        this(configuration,resources,process,coordinators,observations,clock,calculator,active,System::nanoTime);
    }
    NativeValidationScheduler(MongoConfigurationDomain configuration,ValidationMemberResources.Member resources,ValidationMemberResources process,
            Supplier<NativeValidationStartCoordinator> coordinators,MemoryValidationSchedules observations,Clock clock,ValidationSchedule.Calculator calculator,Runnable active,
            java.util.function.LongSupplier nanoTime){
        this(configuration,resources,process,coordinators,observations,clock,calculator,active,nanoTime,null);
    }
    NativeValidationScheduler(MongoConfigurationDomain configuration,ValidationMemberResources.Member resources,ValidationMemberResources process,
            Supplier<NativeValidationStartCoordinator> coordinators,MemoryValidationSchedules observations,Clock clock,ValidationSchedule.Calculator calculator,Runnable active,
            java.util.function.LongSupplier nanoTime,NativeValidationAlertFacts alertFacts){
        this.alertFacts=alertFacts;
        this.configuration=Objects.requireNonNull(configuration);this.resources=Objects.requireNonNull(resources);this.process=Objects.requireNonNull(process);
        this.coordinators=Objects.requireNonNull(coordinators);this.observations=Objects.requireNonNull(observations);this.clock=Objects.requireNonNull(clock);
        this.calculator=Objects.requireNonNull(calculator);this.active=Objects.requireNonNull(active);
        this.nanoTime=Objects.requireNonNull(nanoTime);
    }
    synchronized void start(){if(closed||started)return;started=true;polling=process.controlTicks(this::dispatch);}
    private void dispatch(){
        if(closed)return;
        try{active.run();sendDue();}catch(TapstateException unavailable){return;}
        long now=nanoTime.getAsLong();if(now-nextDiscovery<0||!discovering.compareAndSet(false,true))return;
        now=nanoTime.getAsLong();
        if(now-nextDiscovery<0){discovering.set(false);return;}
        nextDiscovery=now+TimeUnit.MILLISECONDS.toNanos(100);
        final ValidationMemberResources.Control work;
        try{work=resources.admitMaintenanceControl();}
        catch(TapstateException unavailable){discovering.set(false);return;}
        try{work.execute(()->{try{discover();}finally{discovering.set(false);}});}
        catch(RejectedExecutionException|TapstateException unavailable){work.close();discovering.set(false);}
    }
    private void discover(){
        try{scan();}catch(TapstateException unavailable){scanFailed=true;}
        catch(RuntimeException|Error failure){scanFailed=true;throw failure;}
    }
    /** One identity per pass avoids ambient definition enumeration and starvation behind a damaged task. */
    private void scan(){
        require();
        if(scanRevision==null){
            long revision=configuration.configurationRevision();require();
            if(Objects.equals(completedRevision,revision)){nextDiscovery=nanoTime.getAsLong()+TimeUnit.SECONDS.toNanos(1);return;}
            scanRevision=revision;scanFailed=false;capacityDeferred=false;
        }
        final ValidationTaskStore tasks;
        try{tasks=configuration.pollingValidationTasks(this::require);}
        catch(TapstateException unavailable){nextDiscovery=nanoTime.getAsLong()+TimeUnit.SECONDS.toNanos(1);throw unavailable;}
        if(pipeline==null){var found=tasks.pipelines(afterPipeline,1);if(found.isEmpty()){
            long revision=configuration.configurationRevision();require();
            synchronized(this){
                completedRevision=!scanFailed&&!(capacityDeferred&&entries.size()<MAX_TASKS)
                        &&Objects.equals(scanRevision,revision)?revision:null;
            }
            scanRevision=null;afterPipeline=null;afterTask=null;
            nextDiscovery=nanoTime.getAsLong()+TimeUnit.SECONDS.toNanos(completedRevision==null?0:1);return;
        }pipeline=found.getFirst();afterTask=null;}
        var current=pipeline;List<String> ids;
        try{ids=tasks.taskIds(current,afterTask,1);}catch(TapstateException failed){afterPipeline=pipeline;pipeline=null;afterTask=null;throw failed;}
        if(ids.isEmpty()){afterPipeline=pipeline;pipeline=null;afterTask=null;return;}
        afterTask=ids.getFirst();var saved=tasks.read(current,afterTask).orElse(null);if(saved==null)return;
        var key=new Key(current,afterTask);var full=saved.settings().full();
        synchronized(this){
            require();
            if(saved.closed()||!full.scheduleEnabled()||full.schedule()==null){entries.remove(key);if(writer!=null)writer.forget(saved.task());return;}
            ensureRegistry();
            if(saved.full().scheduledAdmission()==null){entries.remove(key);publish(saved.task(),saved.revision(),null,null,ValidationScheduleObservations.State.FAILED,ValidationError.RULE_UNSUPPORTED.code(),null,null);return;}
            var previous=entries.get(key);
            if(previous!=null&&previous.task.equals(saved.task())&&previous.revision==saved.revision())return;
            if(previous==null&&entries.size()==MAX_TASKS){capacityDeferred=true;publish(saved.task(),saved.revision(),null,null,ValidationScheduleObservations.State.FAILED,ValidationError.VALUE_LIMIT_EXCEEDED.code(),null,null);return;}
            final Instant next;
            try{next=calculator.nextAfter(full.schedule(),clock.instant(),ValidationSchedule.SearchBudget.DEFAULT);}
            catch(TapstateException invalid){publish(saved.task(),saved.revision(),null,null,ValidationScheduleObservations.State.FAILED,invalid.code().code(),null,null,0,invalid);return;}
            var entry=new Entry(saved,next);entries.put(key,entry);publish(entry.task,entry.revision,next,null,ValidationScheduleObservations.State.WAITING,null,null,null);
        }
    }
    private void waitForEmptyInventoryPoll() {
        // The fast ticks walk populated inventories and dispatch due occurrences. An empty
        // inventory needs only a bounded change probe, matching report-history discovery.
        nextDiscovery=nanoTime.getAsLong()+TimeUnit.SECONDS.toNanos(1);
    }
    private void ensureRegistry(){
        if (starts != null) return;
        require();
        var reserved = resources.reserve(new ValidationLocalBudget.Amount(8L * 1024 * 1024, 2, 0, 0), 0);
        MemoryValidationSchedules.Writer created=null;
        try{
            coordinator=coordinators.get();var entry=coordinator.context();origin=new ValidationScheduleObservations.Origin(entry.node(),entry.boot(),entry.member(),entry.incarnation());
            created=observations.open(origin);writer=created;
            // Keep connector I/O off the trigger worker. One preparation at a time leaves room
            // for a response, a retained definition, a native probe and the next trigger read.
            preparations = worker("validation-schedule-prepare", reserved::close);
            starts = worker("validation-schedule-start", preparations::shutdown);
        }catch(RuntimeException|Error failed){if(created!=null)created.close();reserved.close();throw failed;}
    }
    private static ThreadPoolExecutor worker(String name, Runnable onExit) {
        return new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(16), task -> {
            var thread = new Thread(task, name);
            thread.setDaemon(true);
            return thread;
        }, new ThreadPoolExecutor.AbortPolicy()) {
            @Override protected void terminated() { onExit.run(); }
        };
    }
    private synchronized void sendDue(){
        require();var now=clock.instant();
        if(highWater!=null&&now.isBefore(highWater))return;highWater=now;
        if(starts==null)return;
        for(var entry:entries.values()){
            if(entry.pending||now.isBefore(entry.next))continue;var due=entry.next;
            entry.next=calculator.nextAfter(entry.schedule,now,ValidationSchedule.SearchBudget.DEFAULT);
            if(Duration.between(due,now).compareTo(LATENESS)>0){publish(entry.task,entry.revision,entry.next,due,ValidationScheduleObservations.State.SKIPPED_LATE,null,null,null);continue;}
            var request=new Due(entry,due,command(entry.task,entry.revision,due));entry.pending=true;
            try{starts.execute(() -> runStage(request, null));}
            catch(RejectedExecutionException full){entry.pending=false;publish(entry.task,entry.revision,entry.next,due,ValidationScheduleObservations.State.FAILED,ValidationError.VALUE_LIMIT_EXCEEDED.code(),request.command(),null);}
        }
    }
    private void runStage(Due due, Triggered triggered) {
        boolean handedOff = false;
        try {
            require();
            if (triggered != null) {
                prepare(due, triggered);
                return;
            }
            var request = fire(due);
            handedOff = request != null && enqueuePreparation(due, request);
        } catch (TapstateException failed) {
            publish(due.entry().task, due.entry().revision, due.entry().next, due.at(),
                    ValidationScheduleObservations.State.FAILED, failed.code().code(), due.command(), null, 0, failed);
        } catch (RuntimeException | Error defect) {
            publish(due.entry().task, due.entry().revision, due.entry().next, due.at(),
                    ValidationScheduleObservations.State.FAILED, null, due.command(), null, 0, defect);
            throw defect;
        } finally {
            // The accepted preparation owns pending until its result is published.
            if (!handedOff) synchronized (this) { due.entry().pending = false; }
        }
    }
    private boolean enqueuePreparation(Due due, Triggered triggered) {
        try {
            preparations.execute(() -> runStage(due, triggered));
            return true;
        } catch (RejectedExecutionException full) {
            publish(due.entry(), due, ValidationScheduleObservations.State.FAILED,
                    ValidationError.VALUE_LIMIT_EXCEEDED.code(), null);
            return false;
        }
    }
    private Triggered fire(Due due) {
        if (skipLate(due, LATENESS)) return null;
        var task = due.entry().task;
        final long sequence;
        ValidationOwner previous = null;
        // Only the operation identity crosses the queue. Never retain the saved definition there.
        try (var frame = resources.admitMetadata()) {
            frame.requireRetained(resources);
            var saved = configuration.validationTasks(this::require).read(task.pipelineId(), task.taskId()).orElse(null);
            require();
            if (saved == null || saved.closed() || !saved.task().equals(task)
                    || saved.revision() != due.entry().revision || !saved.settings().full().scheduleEnabled()) return null;
            var mode = saved.full();
            var permission = mode.permission();
            var watermark = mode.scheduledAdmission();
            // This is only an early refusal. The original CONFIG transaction arbitrates the ticket again.
            if (watermark != null && watermark.lastDue() != null && !due.at().isAfter(watermark.lastDue())) return null;
            if (permission != null && permission.start().commandId().equals(due.command().toString())) return null;
            if (permission != null && permission.phase() != ValidationTaskStore.Phase.CLOSED) {
                if (!permission.start().task().equals(task)) return null;
                previous = permission.start().run().owner();
            }
            sequence = mode.nextStartSequence();
        }
        require();
        if (skipLate(due, LATENESS)) return null;
        var operation = new ValidationOperation(coordinator.context(), task.pipelineId(), task.taskId(),
                task.generation(), due.entry().revision, sequence, due.command());
        return new Triggered(operation, previous);
    }
    private void prepare(Due due, Triggered triggered) {
        if (skipLate(due, ADMISSION_WINDOW)) return;
        // The trigger frame is already closed. Lease I/O uses its own paid response and
        // cannot stall other triggers or carry a saved definition across the queue.
        if (triggered.previous() != null) {
            var lease = coordinator.scheduledOwnerLease(triggered.previous());
            require();
            if (skipLate(due, ADMISSION_WINDOW)) return;
            if (lease != ValidationOperation.OwnerLease.NOT_LIVE) {
                publish(due.entry(), due, ValidationScheduleObservations.State.SKIPPED_BUSY, null, null);
                return;
            }
        }
        var operation = triggered.operation();
        try (var result = coordinator.startScheduled(operation, due.at().plus(ADMISSION_WINDOW))) {
            if (NativeValidationStartCoordinator.skippedLate(result)) {
                publish(due.entry(), due, ValidationScheduleObservations.State.SKIPPED_LATE, null, null);
                return;
            }
            var value=result.value();var state=switch(value.outcome()){
                case PENDING,ACCEPTED->ValidationScheduleObservations.State.START_REQUESTED;
                case BUSY->ValidationScheduleObservations.State.SKIPPED_BUSY;
                case UNKNOWN->ValidationScheduleObservations.State.UNKNOWN;
                case CAPACITY,REJECTED->ValidationScheduleObservations.State.FAILED;
            };
            publish(due.entry().task,due.entry().revision,due.entry().next,due.at(),state,value.reason(),due.command(),value.run(),operation.sequence());
        }
    }
    private boolean skipLate(Due due, Duration window) {
        var now = clock.instant();
        if (!now.isBefore(due.at()) && !now.isAfter(due.at().plus(window))) return false;
        publish(due.entry(), due, ValidationScheduleObservations.State.SKIPPED_LATE, null, null);
        return true;
    }
    private void publish(Entry entry,Due due,ValidationScheduleObservations.State state,String reason,String run){
        publish(entry.task,entry.revision,entry.next,due.at(),state,reason,due.command(),run);
    }
    private synchronized void publish(ValidationReportAdmission.Task task,long revision,Instant next,Instant last,ValidationScheduleObservations.State state,String reason,UUID command,String run){
        publish(task,revision,next,last,state,reason,command,run,0);
    }
    private synchronized void publish(ValidationReportAdmission.Task task,long revision,Instant next,Instant last,ValidationScheduleObservations.State state,String reason,UUID command,String run,long sequence){
        publish(task,revision,next,last,state,reason,command,run,sequence,null);
    }
    private synchronized void publish(ValidationReportAdmission.Task task,long revision,Instant next,Instant last,
            ValidationScheduleObservations.State state,String reason,UUID command,String run,long sequence,Throwable cause){
        if(closed||writer==null)return;
        var at=clock.instant();
        writer.publish(new ValidationScheduleObservations.Fact(task,revision,origin,at,next,last,state,reason,command,run,sequence));
        // A refused coordinator can supply a deterministic candidate ID even if CONFIG never admitted it.
        if(state==ValidationScheduleObservations.State.FAILED&&alertFacts!=null)
            alertFacts.schedule(task,revision,at,command==null?null:command.toString(),last,reason,cause);
    }
    private void require(){if(closed)throw new TapstateException(ValidationError.INVALID_CONTRACT,Map.of("field","schedule.contextClosed"),null);active.run();}
    @Override public synchronized void close(){
        if(closed)return;closed=true;if(polling!=null)polling.cancel(false);entries.clear();if(writer!=null)writer.close();if(starts!=null)starts.shutdown();
    }
    static UUID command(ValidationReportAdmission.Task task,long revision,Instant occurrence){
        return ValidationScheduleIdentity.command(task.clusterId(), task.pipelineId(), task.taskId(), task.generation(), revision, occurrence);
    }
}
