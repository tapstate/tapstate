package io.tapstate.spi.store;

import io.tapstate.core.validation.*;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.time.Instant;

/** CONFIG report queries and original terminal mirrors over the existing report/difference resources. */
public interface ValidationReports {
    record Reference(String pipelineId,String taskId,ValidationMode mode,String runId,UUID taskGeneration,long sequence){
        public Reference{pipelineId=identifier(pipelineId,"report.pipeline");taskId=identifier(taskId,"report.task");
            runId=identifier(runId,"report.run");Objects.requireNonNull(mode);Objects.requireNonNull(taskGeneration);
            if(sequence<1||sequence==Long.MAX_VALUE)throw invalid("report.sequence");}
    }
    record Paging(int offset,int limit){
        public Paging{if(offset<0||offset>4096||limit<1||limit>100)throw invalid("report.page");}
    }
    record Page<T>(List<T> items,long total,Paging page){
        public Page{items=List.copyOf(items);Objects.requireNonNull(page);if(total<0||items.size()>page.limit())throw invalid("report.page");}
    }
    record Summary(Reference reference,ValidationMethod method,boolean closed,ValidationRunState terminal,
            Instant terminalKnownAt,Instant endedAt,ValidationReportMetadata.Window window,long rootCount,long retainedBytes,
            int countedTables,int mismatchedTables,ValidationControlStore.StopReason stopReason){
        public Summary(Reference reference,ValidationMethod method,boolean closed,ValidationRunState terminal,
                Instant terminalKnownAt,Instant endedAt,ValidationReportMetadata.Window window,long rootCount,long retainedBytes,
                int countedTables,int mismatchedTables){
            this(reference,method,closed,terminal,terminalKnownAt,endedAt,window,rootCount,retainedBytes,countedTables,mismatchedTables,null);
        }
        public Summary{Objects.requireNonNull(reference);Objects.requireNonNull(method);
            if(rootCount<0||retainedBytes<0||countedTables<0||mismatchedTables<0||mismatchedTables>countedTables
                    ||terminal!=null&&(!closed||!terminal.terminal()||terminalKnownAt==null))throw invalid("report.summary");}
    }
    /** Original, complete comparison while both committed images were stable. Never inferred from samples. */
    record Confirmation(Instant from, Instant through, long checkedRoots, long differentRoots) {
        public Confirmation {
            if (from == null || through == null || through.isBefore(from)
                    || differentRoots < 0 || checkedRoots < differentRoots) throw invalid("report.confirmation");
        }
        public boolean applies(ValidationRunSpec spec, ValidationRunState state, ValidationReportMetadata.Window window) {
            return directFullColumn(spec, state, window, from, through);
        }
    }

    private static boolean directFullColumn(ValidationRunSpec spec, ValidationRunState state,
            ValidationReportMetadata.Window window, Instant from, Instant through) {
            return state == ValidationRunState.COMPLETED && spec.mode() == ValidationMode.FULL
                    && spec.method() == ValidationMethod.FULL_COLUMN && spec.task().mappings().size() == 1
                    && spec.task().mappings().getFirst().operator() == null
                    && spec.task().mappings().getFirst().outputKind() == ValidationTaskSpec.OutputKind.SYNC
                    && window != null && window.finishedAt() != null
                    && !from.isBefore(window.startedAt()) && !through.isAfter(window.finishedAt());
    }
    /** Unchanged live pipeline counters around a clean scan. Never a database snapshot assertion. */
    record MonitorWindow(Instant from, Instant through, long checkedRoots, long sourceReads, long targetWrites,
                         long jobId, long executionId) {
        public MonitorWindow {
            if (from == null || through == null || !through.isAfter(from) || checkedRoots < 0
                    || sourceReads < 0 || targetWrites < 0 || jobId == 0 || executionId == 0)
                throw invalid("report.monitorWindow");
        }
        public boolean applies(ValidationRunSpec spec, ValidationRunState state, ValidationReportMetadata.Window window) {
            return directFullColumn(spec, state, window, from, through);
        }
    }

    record Snapshot(ValidationReportAdmission.Start admission,ValidationRunSpec specification,boolean closed,
            ValidationRunState terminal,Instant terminalKnownAt,Instant endedAt,ValidationReportMetadata.Window window,ValidationReportMetadata.Failure failure,
            long rootCount,long retainedBytes,List<ValidationCountCheck> counts,List<ValidationTableFailure> tableFailures,
            ValidationControlStore.StopReason stopReason, Set<String> generatedRootIds, Instant drainedAt, Confirmation confirmation, MonitorWindow monitorWindow,
            List<ValidationAggregate> aggregates){
        public Snapshot(ValidationReportAdmission.Start admission, ValidationRunSpec specification, boolean closed,
                ValidationRunState terminal, Instant terminalKnownAt, Instant endedAt, ValidationReportMetadata.Window window,
                ValidationReportMetadata.Failure failure, long rootCount, long retainedBytes, List<ValidationCountCheck> counts,
                List<ValidationTableFailure> tableFailures, ValidationControlStore.StopReason stopReason, Set<String> generatedRootIds,
                Instant drainedAt, Confirmation confirmation, MonitorWindow monitorWindow) {
            this(admission, specification, closed, terminal, terminalKnownAt, endedAt, window, failure, rootCount, retainedBytes,
                    counts, tableFailures, stopReason, generatedRootIds, drainedAt, confirmation, monitorWindow, List.of());
        }
        public Snapshot(ValidationReportAdmission.Start admission,ValidationRunSpec specification,boolean closed,
                ValidationRunState terminal,Instant terminalKnownAt,Instant endedAt,ValidationReportMetadata.Window window,
                ValidationReportMetadata.Failure failure,long rootCount,long retainedBytes,List<ValidationCountCheck> counts,
                List<ValidationTableFailure> tableFailures,ValidationControlStore.StopReason stopReason,Set<String> generatedRootIds,
                Instant drainedAt){
            this(admission,specification,closed,terminal,terminalKnownAt,endedAt,window,failure,rootCount,retainedBytes,
                    counts,tableFailures,stopReason,generatedRootIds,drainedAt,null,null);
        }
        public Snapshot(ValidationReportAdmission.Start admission,ValidationRunSpec specification,boolean closed,
                ValidationRunState terminal,Instant terminalKnownAt,Instant endedAt,ValidationReportMetadata.Window window,
                ValidationReportMetadata.Failure failure,long rootCount,long retainedBytes,List<ValidationCountCheck> counts,
                List<ValidationTableFailure> tableFailures,ValidationControlStore.StopReason stopReason,Set<String> generatedRootIds){
            this(admission,specification,closed,terminal,terminalKnownAt,endedAt,window,failure,rootCount,retainedBytes,
                    counts,tableFailures,stopReason,generatedRootIds,null,null,null);
        }
        public Snapshot(ValidationReportAdmission.Start admission,ValidationRunSpec specification,boolean closed,
                ValidationRunState terminal,Instant terminalKnownAt,Instant endedAt,ValidationReportMetadata.Window window,
                ValidationReportMetadata.Failure failure,long rootCount,long retainedBytes,List<ValidationCountCheck> counts,
                List<ValidationTableFailure> tableFailures,ValidationControlStore.StopReason stopReason){
            this(admission,specification,closed,terminal,terminalKnownAt,endedAt,window,failure,rootCount,retainedBytes,counts,tableFailures,stopReason,Set.of());
        }
        public Snapshot(ValidationReportAdmission.Start admission,ValidationRunSpec specification,boolean closed,
                ValidationRunState terminal,Instant terminalKnownAt,Instant endedAt,ValidationReportMetadata.Window window,
                ValidationReportMetadata.Failure failure,long rootCount,long retainedBytes,List<ValidationCountCheck> counts,
                List<ValidationTableFailure> tableFailures){
            this(admission,specification,closed,terminal,terminalKnownAt,endedAt,window,failure,rootCount,retainedBytes,counts,tableFailures,null);
        }
        public boolean observationsVisible(){return visible(closed,terminal,stopReason);}
        public Snapshot(ValidationReportAdmission.Start admission,ValidationRunSpec specification,boolean closed,
                ValidationRunState terminal,Instant terminalKnownAt,Instant endedAt,ValidationReportMetadata.Window window,
                ValidationReportMetadata.Failure failure,long rootCount,long retainedBytes,List<ValidationCountCheck> counts){
            this(admission,specification,closed,terminal,terminalKnownAt,endedAt,window,failure,rootCount,retainedBytes,counts,List.of());
        }
        public Snapshot{
            aggregates = List.copyOf(aggregates);
            if (!aggregates.isEmpty() && (!closed || terminal != ValidationRunState.COMPLETED || failure != null
                    || stopReason != null || window == null || window.finishedAt() == null))
                throw invalid("report.aggregateWindow");
            if (monitorWindow != null && (confirmation != null || !monitorWindow.applies(specification,terminal,window)
                    || rootCount != 0 || !tableFailures.isEmpty() || failure != null || stopReason != null || !counts.isEmpty()))
                throw invalid("report.monitorScope");
            if (confirmation != null && (!confirmation.applies(specification,terminal,window)
                    || confirmation.differentRoots() != rootCount || !tableFailures.isEmpty() || failure != null
                    || stopReason != null || !counts.isEmpty())) throw invalid("report.confirmationScope");
            generatedRootIds = Set.copyOf(generatedRootIds);
            Objects.requireNonNull(admission);Objects.requireNonNull(specification);counts=List.copyOf(counts);tableFailures=List.copyOf(tableFailures);
            checkDrain(drainedAt, terminal, admission.run().mode());
            if(!admission.run().specHash().equals(specification.fingerprint())||rootCount<0||retainedBytes<0
                    ||terminal!=null&&(!terminal.terminal()||!closed||terminalKnownAt==null)||terminal==null&&terminalKnownAt!=null
                    ||aggregates.size()+counts.size()+tableFailures.size()>specification.task().mappings().size())
                throw invalid("report.snapshot");
        }
        public ValidationResultStore.Report report(){return admission.report();}
        public Reference reference(){return new Reference(admission.task().pipelineId(),admission.task().taskId(),admission.run().mode(),
                admission.run().runId(),admission.task().generation(),admission.sequence());}
    }
    record RootSummary(String id,ValidationRoot root,Map<String,Object> summary){
        public RootSummary{id=hash(id);Objects.requireNonNull(root);summary=owned(summary,128L*1024);}
    }
    record RootDetail(String id,long revision,ValidationRoot root,Map<String,Object> observation){
        public RootDetail{id=hash(id);if(revision<1)throw invalid("report.rootRevision");
            Objects.requireNonNull(root);observation=owned(observation,8L*1024*1024);}
    }
    /**
     * Caller supplies a known original CACHE retirement, never a request DTO or a cross-store commit
     * claim. CONFIG verifies its exact sealed report identity; this cannot reopen publication or birth.
     * This is a trusted internal SPI. The store checks identity and state, but cannot observe physical
     * release. Only the original execution may supply drainedAt after all readers and processors have
     * released. Never populate it from external input, history replay or an observed terminal status.
     */
    record TerminalMirror(ValidationControlStore.Status known,Instant knownAt,ValidationReportMetadata.Window window,
                          ValidationReportMetadata.Failure failure, Set<String> generatedRootIds, Instant drainedAt, Confirmation confirmation, MonitorWindow monitorWindow){
        public TerminalMirror(ValidationControlStore.Status known,Instant knownAt,ValidationReportMetadata.Window window,
                              ValidationReportMetadata.Failure failure, Set<String> generatedRootIds) {
            this(known,knownAt,window,failure,generatedRootIds,null,null,null);
        }
        public TerminalMirror(ValidationControlStore.Status known,Instant knownAt,ValidationReportMetadata.Window window,
                              ValidationReportMetadata.Failure failure, Set<String> generatedRootIds, Instant drainedAt) {
            this(known,knownAt,window,failure,generatedRootIds,drainedAt,null,null);
        }
        public TerminalMirror(ValidationControlStore.Status known,Instant knownAt,ValidationReportMetadata.Window window,
                              ValidationReportMetadata.Failure failure) {
            this(known,knownAt,window,failure,Set.of());
        }
        public TerminalMirror{
            generatedRootIds = Set.copyOf(generatedRootIds);
            Objects.requireNonNull(known);Objects.requireNonNull(knownAt);
            if(!known.retired()||!known.state().terminal()||known.run().admission()==null||known.run().snapshot()==null)
                throw invalid("report.terminalMirror");
            checkDrain(drainedAt, known.state(), known.run().identity().mode());
        }
    }
    static boolean supportsDrain(ValidationRunState state, ValidationMode mode) {
        return mode == ValidationMode.FULL && (state == ValidationRunState.STOPPED || state == ValidationRunState.FAILED);
    }
    /** Validate both new and retained evidence before it can be applied to a terminal report. */
    static void checkDrain(Instant drainedAt, ValidationRunState terminal, ValidationMode mode) {
        if (drainedAt != null && !supportsDrain(terminal, mode))
            throw invalid("report.drainedAt");
    }
    /** Original in-progress observation facts; this carries no terminal claim or publication reopening. */
    record Observation(ValidationResultStore.Report report,ValidationReportMetadata.Window window,ValidationReportMetadata.Failure failure){
        public Observation{Objects.requireNonNull(report);}
    }
    enum Mirror { APPLIED,DUPLICATE,CLOSED_OR_EXPIRED }
    /** Known immutable CACHE terminal copies occupy the same pool while their CONFIG mirror is pending. */
    record Retention(ValidationReportAdmission.Task task,ValidationMode mode,int keep,List<ValidationControlStore.Status> pending){
        public Retention{Objects.requireNonNull(task);Objects.requireNonNull(mode);pending=List.copyOf(pending);
            if(keep<1||keep>100||pending.size()>128)throw invalid("report.retention");
            for(var status:pending)if(!status.retired()||!status.state().terminal()||status.run().admission()==null
                    ||!status.run().admission().task().equals(task)||status.run().identity().mode()!=mode)throw invalid("report.pendingTerminal");}
        public Retention(ValidationReportAdmission.Task task,ValidationMode mode,int keep){this(task,mode,keep,List.of());}
    }
    record Cleanup(int removed,int retained,boolean blocked){
        public Cleanup{if(removed<0||retained<0)throw invalid("report.cleanup");}
    }
    Page<Summary> history(String pipelineId,String taskId,ValidationMode mode,Paging page);
    /** Stream a single generation, newest admission first. Project before advancing the cursor.
     * Projections must be pure (the transaction can retry) and must not retain snapshots. Null projections are omitted. */
    default <T> List<T> recentFull(ValidationReportAdmission.Task task, int limit,
            java.util.function.Function<Snapshot,T> project) {
        throw invalid("report.recentFullUnsupported");
    }
    default Map<String,Summary> latestSummaries(String pipelineId,java.util.Collection<String> taskIds,ValidationMode mode){return Map.of();}
    Optional<Snapshot> find(Reference reference);
    Page<RootSummary> roots(Reference reference,Paging page);
    Optional<RootDetail> root(Reference reference,String rootHash);
    static boolean visible(boolean closed,ValidationRunState state,ValidationControlStore.StopReason reason){
        return closed && (state==ValidationRunState.COMPLETED ||
                state==ValidationRunState.STOPPED && reason==ValidationControlStore.StopReason.PROBLEM_LIMIT);
    }
    /** Public FULL reads require an archived result. Internal observation checks can still use root. */
    default Optional<RootDetail> publishedRoot(Reference reference,String rootHash){
        return find(reference).filter(Snapshot::observationsVisible).flatMap(report -> root(reference,rootHash));
    }
    Mirror mirror(TerminalMirror command);
    Mirror observe(Observation command);
    Cleanup retain(Retention command);

    private static io.tapstate.core.common.TapstateException invalid(String field){return new io.tapstate.core.common.TapstateException(
            ValidationError.INVALID_CONTRACT,Map.of("field",field),null);}
    private static String identifier(String value,String field){if(value==null||value.isBlank())throw invalid(field);
        ValidationError.fieldName(value,field);return value;}
    private static String hash(String value){if(value==null||!value.matches("[a-f0-9]{64}"))throw invalid("report.rootHash");return value;}
    private static Map<String,Object> owned(Map<String,Object> value,long bytes){return ValidationValues.ownRow(value,
            new ValidationValues.Limits(bytes,65536,64)).fields();}
}
