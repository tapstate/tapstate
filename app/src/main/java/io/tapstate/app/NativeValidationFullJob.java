package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.ProcessorSupplier;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.Stage;
import io.tapstate.core.lifecycle.Staged;
import io.tapstate.runtime.engine.StageTimer;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.engine.validation.*;
import io.tapstate.spi.store.ValidationResultStore;
import java.util.*;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/** Assembly of one original full scan; only member-local factory tokens travel through Jet. */
final class NativeValidationFullJob implements ValidationRunLifecycle.Activation {
    interface Plan {
        /** Construction is metadata-only; each mapping opens its independently admitted reads later. */
        default List<ValidationFullScan.Mapping> mappings(){return List.of();}
        default List<ValidationCountScan.Mapping> counts(){return List.of();}
        /** Actual native/callback/row drain, including cancellation and failed opening. */
        boolean drained();
        default void finishMapping(Runnable requireCurrent) {}
        /** Late native/cleanup failures remain observable until every original handle has drained. */
        default Throwable failure(){return null;}
        /** Idempotently close original resources on admitted I/O, including concurrent cancellation. This call alone does not prove drain. */
        void close();
    }
    @FunctionalInterface interface Factory {
        Plan prepare(NativeValidationOwnerReservations.Reservation original);
    }
    private final NativeValidationOwnerReservations.Reservation original;
    private final ValidationProcessorRegistry registry;
    private final HazelcastInstance member;
    private final ValidationMemberResources process;
    private final NativeValidationRuns runs;
    private final Factory factory;
    NativeValidationFullJob(NativeValidationOwnerReservations.Reservation original,ValidationProcessorRegistry registry,
            HazelcastInstance member,ValidationMemberResources process,NativeValidationRuns runs,Factory factory) {
        this.original=Objects.requireNonNull(original);this.registry=Objects.requireNonNull(registry);this.member=Objects.requireNonNull(member);
        this.process=Objects.requireNonNull(process);this.factory=Objects.requireNonNull(factory);
        this.runs=Objects.requireNonNull(runs);
    }
    @Override public ValidationRunLifecycle.Readiness readiness(){original.requireReserved();return ValidationRunLifecycle.Readiness.READY;}
    @Override public ValidationRunLifecycle.Execution create() {
        original.requireReserved();var allocation=original.resources();var spec=original.spec();var identity=allocation.budget().identity();
        if(spec.mode()!=ValidationMode.FULL)throw invalid("method");
        var work=new Work(identity,spec,allocation);
        ValidationProcessorRegistry.Run processors=null;
        try {
            var vertex="full-scan";processors=registry.register(identity,Set.of(vertex),original::requireReserved);
            var local=member.getCluster().getLocalMember();
            var graph=new ValidationJobGraph(identity,local.getAddress(),local.getUuid(),new ValidationJobGraph.Limits(1,0,1),processors);
            graph.vertex(vertex,ProcessorSupplier.of(()->new FullScanProcessor(work)));
            return new ValidationJobExecution(identity,graph,processors,member.getJet(),work,original::requireReserved,()->{});
        }catch(RuntimeException|Error failed){
            if(processors!=null){processors.seal();if(processors.processorsExited())processors.forget();}
            work.cancel();throw failed;
        }
    }
    interface ScanWork {
        void launch(java.util.function.Consumer<Runnable> measured);
        boolean finished();
        void throwFailure();
        void cancel();
    }

    /** One entered worker attempt is one unit; queue delay and cooperative polls are not measured. */
    static final class FullScanProcessor extends AbstractProcessor implements Staged {
        private final ScanWork work;
        private StageTimer timer = StageTimer.none(Stage.VALIDATION);
        private Context context;
        private boolean bound;
        FullScanProcessor(ScanWork work) { this.work = Objects.requireNonNull(work); }
        @Override public Stage stage() { return Stage.VALIDATION; }
        @Override protected void init(Context context) { this.context = context; }
        @Override public boolean complete() {
            if (!bound) {
                timer = StageTimer.of(stage(), context, StageTimer.Publication.WORKER); bound = true;
            }
            work.launch(this::measured);
            work.throwFailure(); return work.finished();
        }
        private void measured(Runnable action) {
            var failed = new ValidationFailureLatch();
            long started = timer.begin();
            try { action.run(); } catch (RuntimeException | Error workFailure) { failed.record(workFailure); }
            try { timer.end(started); }
            catch (RuntimeException | Error timingFailure) {
                failed.record(timingFailure); ValidationFailureLatch.addContext(failed.get(), timingFailure);
            }
            if (failed.get() instanceof Error fatal) throw fatal;
            if (failed.get() instanceof RuntimeException failure) throw failure;
        }
        StageTimer timing() { return timer; }
        @Override public void close() { work.cancel(); }
    }

    private final class Work implements ValidationJobExecution.Work, ScanWork {
        final ValidationRunIdentity identity;final ValidationRunSpec spec;final ValidationMemberResources.Run allocation;
        final ValidationFailureLatch failures=new ValidationFailureLatch();
        final AtomicBoolean attempted=new AtomicBoolean(),cancelled=new AtomicBoolean(),cleanupRequested=new AtomicBoolean();
        // Publishes the original worker/cleanup handles; their lifecycle APIs serialize cancellation and release.
        @SuppressWarnings("java:S3077")
        volatile Plan plan;
        // Publishes the original worker/cleanup handles; their lifecycle APIs serialize cancellation and release.
        @SuppressWarnings("java:S3077")
        volatile ValidationFullScan scan;
        // Publishes the original worker/cleanup handles; their lifecycle APIs serialize cancellation and release.
        @SuppressWarnings("java:S3077")
        volatile ValidationCountScan counts;
        // Publishes the original worker/cleanup handles; their lifecycle APIs serialize cancellation and release.
        @SuppressWarnings("java:S3077")
        volatile ValidationLocalBudget.Reservation planLease;
        volatile boolean workerOutstanding,finished,cleanupExited;
        private final ValidationMonitor.Reads monitorReads = new ValidationMonitor.Reads(process::executeMonitor);
        private long checkedRoots;
        private boolean differences;
        private final java.util.Set<String> failedMappings = java.util.concurrent.ConcurrentHashMap.newKeySet();
        Work(ValidationRunIdentity identity,ValidationRunSpec spec,ValidationMemberResources.Run allocation) {
            this.identity=identity;this.spec=spec;this.allocation=allocation;
        }
        @Override public boolean finished() { return finished; }
        @Override public void launch(java.util.function.Consumer<Runnable> measured){
            Objects.requireNonNull(measured);
            if(!attempted.compareAndSet(false,true))return;
            if(cancelled.get())return;
            workerOutstanding=true;
            try {allocation.executeCheck(()->{
                try { measured.accept(this::scan); }
                catch(RuntimeException|Error failed){record(failed);}
                finally{workerOutstanding=false;finished=true;releasePlan();}
                if(failures.get() instanceof Error fatal)throw fatal;
            },()->workerOutstanding=false);}
            catch(RejectedExecutionException rejected){workerOutstanding=false;var failed=new TapstateException(ValidationError.READ_FAILED,Map.of("table","validation-full-scan"),rejected);record(failed);cancel();throw failed;}
            catch(RuntimeException|Error uncertain){record(uncertain);cancel();throw uncertain;}
        }
        private void scan() {
            try{
                require();planLease=allocation.budget().reserve(new ValidationLocalBudget.Amount(8L*1024*1024,0,0,0));
                plan=Objects.requireNonNull(factory.prepare(original),"full scan plan");require();
                if(spec.method()==ValidationMethod.COUNT){
                    counts=new ValidationCountScan(identity,spec,plan.counts(),this::require,check->{
                        var result=original.access().results().publishCount(new ValidationResultStore.CountWrite(
                                new ValidationResultStore.Report(identity,original.request.startSequence()),spec,check));
                        if(result!=ValidationResultStore.Publication.APPLIED&&result!=ValidationResultStore.Publication.DUPLICATE)throw invalid("countPublicationClosed");
                    }, this::publishTableFailure);
                    require();counts.run();
                }else{
                    scan=new ValidationFullScan(identity,spec,plan.mappings(),this::require,this::publishRoot,
                            new ValidationFullScan.Completion(this::publishTableFailure,
                                    () -> plan.finishMapping(this::require), this::publishAggregate));
                    var observation = runs.monitor == null ? null : runs.monitor.open(original, this::require, monitorReads);
                    require();scan.run();
                    if (observation != null && scan.complete() && failedMappings.isEmpty() && !differences) {
                        require();
                        original.monitorWindow.set(observation.finish(checkedRoots, this::require));
                    }
                }
            }
            catch(RuntimeException|Error failed){recordReadFailure(failed);}
            finally{try{closePlan();}catch(RuntimeException|Error failed){record(failed);}}
            if(failures.get() instanceof Error fatal)throw fatal;
        }
        void require(){
            throwFailure();if(cancelled.get())throw new NativeValidationCancellation(identity.owner().nodeId());
            original.requireReserved();
        }
        private void publishAggregate(ValidationAggregate aggregate) {
            require();
            var report = new ValidationResultStore.Report(identity, original.request.startSequence());
            var result = original.access().results().publishAggregate(new ValidationResultStore.AggregateWrite(report, spec, aggregate));
            require();
            if (result != ValidationResultStore.Publication.APPLIED && result != ValidationResultStore.Publication.DUPLICATE)
                throw invalid("aggregatePublicationClosed");
        }
        private void publishTableFailure(String mapping, ValidationPairException failure) {
            require();
            var diagnosis = runs.tableDiagnosis(failure.diagnosis());
            var message = new StringBuilder();
            int bytes = 0;
            for (var characters = diagnosis.message().codePoints().iterator(); characters.hasNext();) {
                int point = characters.nextInt();
                int width = point <= 0x7f ? 1 : point <= 0x7ff ? 2 : point <= 0xffff ? 3 : 4;
                if (bytes + width > 256) break;
                message.appendCodePoint(point);
                bytes += width;
            }
            var summary = new ValidationTableFailure(mapping, failure.side(), diagnosis.code(), message.toString());
            var report = new ValidationResultStore.Report(identity, original.request.startSequence());
            var result = original.access().results().publishTableFailure(new ValidationResultStore.TableFailureWrite(report, spec, summary));
            if (result != ValidationResultStore.Publication.APPLIED && result != ValidationResultStore.Publication.DUPLICATE)
                throw invalid("tableFailurePublicationClosed");
            failedMappings.add(mapping);
        }
        void publishRoot(ValidationRootCheck check){
            checkedRoots++;
            if(check.observedAgreement())return;
            differences=true;
            var write=new ValidationResultStore.RootWrite(new ValidationResultStore.Report(identity,original.request.startSequence()),check,spec.task().hasOperatorBindings()?spec:null);
            while(true){
                require();var admitted=runs.publishRoot(write);
                if(admitted.isEmpty()){
                    java.util.concurrent.locks.LockSupport.parkNanos(java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(1));
                    continue;
                }
                final ValidationResultStore.Publication result;
                try{result=admitted.orElseThrow().toCompletableFuture().join();}
                catch(java.util.concurrent.CompletionException failed){
                    var cause=failed.getCause();
                    if(cause instanceof Error fatal)throw fatal;
                    if(cause instanceof RuntimeException runtime)throw runtime;
                    throw failed;
                }
                require();
                if(result!=ValidationResultStore.Publication.APPLIED&&result!=ValidationResultStore.Publication.DUPLICATE)throw invalid("publicationClosed");
                return;
            }
        }
        @Override public boolean businessComplete(){
            var current=scan;var scalar=counts;var prepared=plan;
            boolean drained=prepared==null||cleanupExited&&prepared.drained();recordPlanFailure();
            return finished&&drained&&(current!=null&&current.complete()||scalar!=null&&scalar.complete())&&failures.get()==null;
        }
        @Override public List<ValidationRunLifecycle.Table> tables(){
            var row=scan;var scalar=counts;int completed=row!=null?row.completedMappings():scalar!=null?scalar.completedMappings():0;
            String reading=row!=null?row.readingMapping():scalar!=null?scalar.readingMapping():null;
            var result=new ArrayList<ValidationRunLifecycle.Table>();
            for(int index=0;index<spec.task().mappings().size();index++){
                var id=spec.task().mappings().get(index).mappingId();result.add(new ValidationRunLifecycle.Table(id,failedMappings.contains(id)?ValidationRunLifecycle.ReadPhase.READ_FAILED:
                        index<completed?ValidationRunLifecycle.ReadPhase.READ_COMPLETE:
                        id.equals(reading)?ValidationRunLifecycle.ReadPhase.READING:ValidationRunLifecycle.ReadPhase.PENDING));
            }
            return List.copyOf(result);
        }
        @Override public boolean readersReleased(){
            boolean done=!workerOutstanding&&runs.publicationsDrained(identity)&&(plan==null||cleanupExited&&plan.drained());
            recordPlanFailure();if(done)releasePlan();return done;
        }
        @Override public Throwable failure(){recordPlanFailure();return failures.get();}
        @Override public void cancel(){
            cancelled.set(true);
            monitorReads.cancel();
            var current=scan;if(current!=null)current.cancel();var scalar=counts;if(scalar!=null)scalar.cancel();
            maintain();
        }
        @Override public void maintain(){
            var current=plan;if(!cancelled.get()||current!=null&&cleanupExited&&current.drained())return;
            if(cleanupRequested.compareAndSet(false,true))process.cleanup(this::closePlan).whenComplete((ignored,failed)->{
                if(failed!=null)record(failed);
                cleanupRequested.set(false);releasePlan();
            });
        }
        void closePlan(){
            var cleanup=new ValidationFailureLatch();
            try{var current=scan;if(current!=null)current.closeActive();}catch(RuntimeException|Error failed){cleanup.record(failed);}
            try{var current=plan;if(current!=null){current.close();cleanupExited=true;}}catch(RuntimeException|Error failed){cleanup.record(failed);}
            if(cleanup.get() instanceof Error fatal)throw fatal;if(cleanup.get() instanceof RuntimeException failed)throw failed;
        }
        void releasePlan(){
            var lease=planLease;var current=plan;
            if(lease!=null&&!workerOutstanding&&(current==null||cleanupExited&&current.drained()))lease.close();
        }
        private void recordReadFailure(Throwable failed){NativeValidationCancellation.record(failures,failed,cancelled.get());}
        void record(Throwable failed){failures.record(failed);ValidationFailureLatch.addContext(failures.get(),failed);}
        void recordPlanFailure(){var current=plan;if(current!=null){var failed=current.failure();if(failed!=null)recordReadFailure(failed);}}
        @Override public void throwFailure(){recordPlanFailure();if(failures.get() instanceof Error fatal)throw fatal;if(failures.get() instanceof RuntimeException failed)throw failed;}
    }
    private static TapstateException invalid(String field){return new TapstateException(ValidationError.INVALID_CONTRACT,Map.of("field","fullJob."+field),null);}
}
