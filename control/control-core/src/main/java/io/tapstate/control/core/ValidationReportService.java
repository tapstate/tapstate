package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.*;
import io.tapstate.spi.store.*;
import java.util.*;

/** Bounded FULL report reads from CONFIG only; no preparation, native owner lookup or execution occurs here. */
public final class ValidationReportService {
    public record Reference(String pipeline,String task,String generation,String sequence,String run) {}
    public record Window(String startedAt,String finishedAt) {}
    public record Failure(String code,Map<String,String> params,String exceptionType,String message,String technical,boolean fatal,
            String rawMessage,String solution) {
        public Failure(String code,Map<String,String> params,String exceptionType,String message,String technical,boolean fatal) {
            this(code,params,exceptionType,message,technical,fatal,null,null);
        }
    }
    public record Summary(Reference reference,String method,boolean closed,String terminal,String terminalKnownAt,String endedAt,Window window,
            String rootCount,String retainedBytes,String countedTables,String mismatchedTables,String stopReason) {}
    public record Page<T>(List<T> items,String total,int offset,int limit) {}
    public record Table(String node,String source,String database,String schema,String table,String modelVersion,String codecBinding) {}
    public record Component(List<String> path,String domain,List<String> logicalTypes,String numericPolicy) {}
    public record Keys(String confirmation,List<Component> source,List<Component> target) {}
    public record ReadStrategy(String strategy,List<Component> physicalKey,String artifactHash,String capabilityHash) {}
    public record DerivedComponent(String origin,String stepId,Component binding) {}
    public record Relation(String id,String parentId,List<String> path,String shape,Table source,
            List<Component> parentKey,List<Component> lookupKey,List<Component> sourceMemberKey,List<Component> targetMemberKey,List<Component> sourcePhysicalKey,
            String artifactHash,String capabilityHash) {}
    public record Rule(String stepId,String kind,String version,String digest) {}
    public record Operator(ReadStrategy source,ReadStrategy target,List<DerivedComponent> comparisonKey,
            List<Relation> relations,List<Rule> rules) {}
    public record Mapping(String id,String outputKind,String output,Table source,Table target,Keys keys,Operator operator,
                          Boolean generatedRootIdValueExempt) {
        public Mapping(String id,String outputKind,String output,Table source,Table target,Keys keys,Operator operator) {
            this(id,outputKind,output,source,target,keys,operator,null);
        }
    }
    public record Boundary(String readId,String contractVersion,String startedAt,String finishedAt) {}
    public record Count(String mapping,String output,String source,String target,String difference,Boundary sourceRead,Boundary targetRead) {}
    public record TableFailure(String mapping,String side,Failure failure) {}
    public record Report(Reference reference,String method,String mappingRevision,String rulesVersion,String fingerprint,List<Mapping> mappings,
            boolean closed,String terminal,String terminalKnownAt,String endedAt,Window window,Failure failure,String rootCount,String retainedBytes,
            List<Count> counts,List<TableFailure> tableFailures,String result,String premise,boolean premiseVerifiedBySystem,String conclusionScope,String physicalDrain,String stopReason) {}
    public record RootSummary(String id,ValidationWireValues.Root root,ValidationWireValues.Value summary) {}
    public record RootDetail(String id,String revision,ValidationWireValues.Root root,ValidationWireValues.Value observation) {}
    public static final class Response<T> implements AutoCloseable {
        private final ValidationMetadataBudget.Lease allocation;private Object owner;private T value;
        private Response(ValidationMetadataBudget.Lease allocation,Object owner,T value){this.allocation=allocation;this.owner=owner;this.value=value;}
        public T value(){allocation.requireRetained(owner);return value;}
        @Override public void close(){value=null;owner=null;allocation.close();}
    }
    private final ValidationReports reports;private final ValidationMetadataBudget budget;
    private final java.util.function.Supplier<ValidationTaskStore> definitions;
    public ValidationReportService(ValidationReports reports, ValidationMetadataBudget budget) {
        this(reports, budget, () -> { throw new TapstateException(ControlError.STORAGE_UNAVAILABLE, Map.of(), null); });
    }
    public ValidationReportService(ValidationReports reports, ValidationMetadataBudget budget,
            java.util.function.Supplier<ValidationTaskStore> definitions) {
        this.reports = Objects.requireNonNull(reports);
        this.budget = Objects.requireNonNull(budget);
        this.definitions = Objects.requireNonNull(definitions);
    }

    public Response<ViewHealth.Result> health(ViewCatalogService views, String pipeline, String view, String task) {
        name(pipeline);
        name(view);
        if (task != null) name(task);
        return read(() -> views.healthTarget(pipeline, view)
                .map(target -> ViewHealth.read(target, definitions.get(), reports, task)).orElse(null));
    }
    public Response<Page<Summary>> history(String pipeline,String task,String offset,String limit){
        name(pipeline);name(task);var page=paging(offset,limit);
        return read(()->{var found=reports.history(pipeline,task,ValidationMode.FULL,page);
            return new Page<>(found.items().stream().map(ValidationReportService::summary).toList(),Long.toString(found.total()),page.offset(),page.limit());});
    }
    private static Summary summary(ValidationReports.Summary value){
        boolean visible=ValidationReports.visible(value.closed(),value.terminal(),value.stopReason());
        return new Summary(reference(value.reference()),value.method().name(),value.closed(),state(value.terminal()),
                instant(value.terminalKnownAt()),instant(value.endedAt()),window(value.window()),
                visible?Long.toString(value.rootCount()):"0",visible?Long.toString(value.retainedBytes()):"0",
                visible?Integer.toString(value.countedTables()):"0",visible?Integer.toString(value.mismatchedTables()):"0",
                value.stopReason()==null?null:value.stopReason().name());
    }
    public Response<Report> report(Reference identity){
        return report(identity,java.util.function.UnaryOperator.identity());
    }
    public Response<Report> report(Reference identity,java.util.function.UnaryOperator<Failure> present){
        var reference=reference(identity);
        return read(()->reports.find(reference).map(value->{
            var spec=value.specification();var comparison=spec.task();
            boolean visible=value.observationsVisible();
            var counts=(visible?value.counts():List.<ValidationCountCheck>of()).stream().map(count->new Count(count.mappingId(),count.outputId(),Long.toString(count.sourceCount()),Long.toString(count.targetCount()),
                    Long.toString(count.difference()),boundary(count.sourceRead()),boundary(count.targetRead()))).toList();
            boolean complete=value.terminal()==ValidationRunState.COMPLETED;
            boolean issues=value.rootCount()!=0||value.counts().stream().anyMatch(count->!count.sameCount());
            var tableFailures=(visible?value.tableFailures():List.<ValidationTableFailure>of()).stream().map(ValidationReportService::tableFailure).map(f -> new TableFailure(f.mapping(),f.side(),present.apply(f.failure()))).toList();
            String result;
            if (!complete) result=value.closed()?"INCOMPLETE":"IN_PROGRESS";
            else if (!tableFailures.isEmpty()) result="COMPLETE_WITH_FAILURES";
            else result=issues?"COMPLETE_WITH_OBSERVATIONS":"COMPLETE_NO_ISSUES_OBSERVED";
            return new Report(reference(value.reference()),spec.method().name(),Long.toString(comparison.mappingRevision()),comparison.comparisonRulesVersion(),spec.fingerprint(),
                    comparison.mappings().stream().map(m -> mapping(m, visible && value.generatedRootIds().contains(m.mappingId()))).toList(),value.closed(),state(value.terminal()),instant(value.terminalKnownAt()),instant(value.endedAt()),
                    window(value.window()),value.failure()==null?null:present.apply(failure(value.failure())),visible?Long.toString(value.rootCount()):"0",visible?Long.toString(value.retainedBytes()):"0",counts,tableFailures,result,
                    "INITIAL_SYNC_FINISHED_AND_BOTH_SIDES_STABLE",false,"READ_OBSERVATIONS_NO_COMMON_TIME_SNAPSHOT","UNKNOWN",
                    value.stopReason()==null?null:value.stopReason().name());
        }).orElse(null));
    }
    public Response<Page<RootSummary>> roots(Reference identity,String offset,String limit){
        var reference=reference(identity);var page=paging(offset,limit);
        return read(()->{
            if(reports.find(reference).filter(ValidationReports.Snapshot::observationsVisible).isEmpty())return null;
            var found=reports.roots(reference,page);
            // Original reports cannot be reborn after expiration. Absence during this read stays distinct from zero roots.
            if(reports.find(reference).filter(ValidationReports.Snapshot::observationsVisible).isEmpty())return null;
            var encoder=new ValidationWireValues.Encoder();
            return new Page<>(found.items().stream().map(value->new RootSummary(value.id(),encoder.root(value.root()),encoder.value(value.summary()))).toList(),
                    Long.toString(found.total()),page.offset(),page.limit());
        });
    }
    public Response<RootDetail> root(Reference identity,String hash){
        var reference=reference(identity);if(hash==null||!hash.matches("[a-f0-9]{64}"))throw invalid("rootHash");
        return read(()->reports.publishedRoot(reference,hash).map(value->{var encoder=new ValidationWireValues.Encoder();
            return new RootDetail(value.id(),Long.toString(value.revision()),encoder.root(value.root()),encoder.value(value.observation()));}).orElse(null));
    }
    /** The acquired process frame covers actual synchronous I/O, decoded facts and the complete wire projection. */
    private <T>Response<T> read(java.util.function.Supplier<T> query){
        var owner=new Object();var allocation=budget.acquire(owner);
        try{return new Response<>(allocation,owner,query.get());}catch(RuntimeException|Error failed){allocation.close();throw failed;}
    }
    private static Mapping mapping(ValidationTaskSpec.Mapping value,boolean generatedRootId){
        var keys=value.keys();
        Keys projected=null;
        if (keys!=null) {
            projected=keys.deferred()
                    ?new Keys(keys.confirmationId(),keys.sourcePaths().stream().map(ValidationReportService::deferredComponent).toList(),
                            keys.targetPaths().stream().map(ValidationReportService::deferredComponent).toList())
                    :new Keys(keys.confirmationId(),keys.source().stream().map(ValidationReportService::component).toList(),
                            keys.target().stream().map(ValidationReportService::component).toList());
        }
        return new Mapping(value.mappingId(),value.outputKind().name(),value.outputId(),table(value.source()),table(value.target()),projected,
                value.operator()==null?null:operator(value.operator()),generatedRootId?Boolean.TRUE:null);
    }
    private static Operator operator(ValidationOperatorBinding value){
        var key=value.comparisonKey().stream().map(c->new DerivedComponent(c.origin().name(),c.stepId(),component(c.binding()))).toList();
        var relations=value.relations().stream().map(r->new Relation(r.id(),r.parentId(),r.path(),r.shape().name(),table(r.source()),
                components(r.parentKey()),components(r.lookupKey()),components(r.sourceMemberKey()),components(r.targetMemberKey()),components(r.sourcePhysicalKey()),
                r.artifactHash(),r.capabilityHash())).toList();
        var rules=value.rules().stream().map(r->new Rule(r.stepId(),r.kind(),r.version(),r.digest())).toList();
        return new Operator(strategy(value.source()),strategy(value.target()),key,relations,rules);
    }
    private static ReadStrategy strategy(ValidationOperatorBinding.Side value){
        return new ReadStrategy(value.strategy().name(),components(value.physicalKey()),value.artifactHash(),value.capabilityHash());
    }
    private static List<Component> components(List<ValidationKeyBinding.Component> values){
        return values.stream().map(ValidationReportService::component).toList();
    }
    private static Table table(ValidationTaskSpec.Table value){return new Table(value.nodeId(),value.sourceId(),value.database(),value.schema(),value.table(),value.modelVersion(),value.codecBinding());}
    private static Component component(ValidationKeyBinding.Component value){return new Component(value.path(),value.domain().name(),value.logicalTypes().stream().sorted().toList(),value.numericPolicy().name());}
    private static Component deferredComponent(List<String> path){return new Component(path,null,List.of(),null);}
    private static TableFailure tableFailure(ValidationTableFailure value){
        return new TableFailure(value.mappingId(),value.side().name(),
                new Failure(value.code(),Map.of(),"TableValidationFailure",value.message(),null,false));
    }
    private static Boundary boundary(ValidationCheckEvent.ReadBoundary value){return new Boundary(value.readId(),value.contractVersion(),value.startedAt().toString(),value.finishedAt().toString());}
    private static Failure failure(ValidationReportMetadata.Failure value){return value==null?null:new Failure(value.code(),value.params(),value.exceptionType(),value.message(),value.technical(),value.fatal());}
    static Window window(ValidationReportMetadata.Window value){return value==null?null:new Window(value.startedAt().toString(),instant(value.finishedAt()));}
    private static String instant(java.time.Instant value){return value==null?null:value.toString();}
    private static String state(ValidationRunState value){return value==null?null:value.name();}
    static Reference reference(ValidationReports.Reference value){return new Reference(value.pipelineId(),value.taskId(),value.taskGeneration().toString(),Long.toString(value.sequence()),value.runId());}
    private static ValidationReports.Reference reference(Reference value){
        if(value==null)throw invalid("reference");name(value.pipeline());name(value.task());name(value.run());
        return new ValidationReports.Reference(value.pipeline(),value.task(),ValidationMode.FULL,value.run(),uuid(value.generation()),number(value.sequence(),false));
    }
    private static ValidationReports.Paging paging(String offset,String limit){
        long start=number(offset,true),size=number(limit,false);if(start>4096||size>20)throw invalid("page");return new ValidationReports.Paging((int)start,(int)size);
    }
    private static long number(String value,boolean zero){
        if(value==null||!value.matches(zero?"0|[1-9][0-9]{0,18}":"[1-9][0-9]{0,18}"))throw invalid("integer");
        try{long parsed=Long.parseLong(value);if(parsed==Long.MAX_VALUE)throw invalid("integer");return parsed;}catch(NumberFormatException bad){throw invalid("integer");}
    }
    private static UUID uuid(String value){try{var id=UUID.fromString(value);if(!id.toString().equals(value))throw invalid("generation");return id;}catch(IllegalArgumentException|NullPointerException bad){throw invalid("generation");}}
    private static void name(String value){if(value==null||value.isBlank())throw invalid("identity");ValidationError.fieldName(value,"report.identity");}
    private static TapstateException invalid(String field){return new TapstateException(ValidationError.INVALID_CONTRACT,Map.of("field","report.request."+field),null);}
}
