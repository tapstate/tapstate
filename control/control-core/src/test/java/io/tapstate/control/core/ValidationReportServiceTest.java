package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.*;
import io.tapstate.spi.store.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

class ValidationReportServiceTest {
    private static final UUID GENERATION=UUID.randomUUID();
    private static final ValidationReportService.Reference ID=new ValidationReportService.Reference("flow","task",GENERATION.toString(),"1","run");
    private static class Reports implements ValidationReports {
        Snapshot row=snapshot();int writes,reads;boolean expireDuringRoots;
        @Override public <T> List<T> recentFull(ValidationReportAdmission.Task task, int limit,
                java.util.function.Function<Snapshot,T> project) {
            assertThat(limit).isEqualTo(12);
            reads++;
            return row == null ? List.of() : List.of(project.apply(row));
        }
        @Override public Page<Summary> history(String pipeline,String task,ValidationMode mode,Paging page){reads++;return new Page<>(List.of(),0,page);}
        @Override public Optional<Snapshot> find(Reference reference){reads++;return Optional.ofNullable(row);}
        @Override public Page<RootSummary> roots(Reference reference,Paging page){reads++;if(expireDuringRoots)row=null;return new Page<>(List.of(),0,page);}
        @Override public Optional<RootDetail> root(Reference reference,String hash){reads++;return Optional.empty();}
        @Override public Mirror mirror(TerminalMirror command){writes++;throw new AssertionError("read cannot mirror");}
        @Override public Mirror observe(Observation command){writes++;throw new AssertionError("read cannot publish");}
        @Override public Cleanup retain(Retention command){writes++;throw new AssertionError("read cannot expire");}
    }
    @Test void aStoppedReportWithoutAConfirmedLimitHidesEvenAFullQuotaOfPartialResults(){
        var reports=new Reports();var original=reports.row;
        reports.row=new ValidationReports.Snapshot(original.admission(),original.specification(),true,ValidationRunState.STOPPED,
                Instant.EPOCH,Instant.EPOCH,null,null,1000,4000,original.counts());
        var service=new ValidationReportService(reports,new ValidationMetadataBudget());
        try(var response=service.report(ID)){
            assertThat(response.value().result()).isEqualTo("INCOMPLETE");
            assertThat(response.value().counts()).isEmpty();
            assertThat(response.value().rootCount()).isEqualTo("0");
        }
        try(var response=service.roots(ID,"0","10")){assertThat(response.value()).isNull();}
    }
    @Test void onlyAnExplicitLimitExposesStoppedObservationsAndNeverClaimsCompletion(){
        var reports=new Reports();var original=reports.row;
        var service=new ValidationReportService(reports,new ValidationMetadataBudget());
        for(var reason:ValidationControlStore.StopReason.values()){
            reports.row=new ValidationReports.Snapshot(original.admission(),original.specification(),true,ValidationRunState.STOPPED,
                    Instant.EPOCH,Instant.EPOCH,null,null,0,1,original.counts(),List.of(),reason);
            try(var response=service.report(ID)){
                assertThat(response.value().stopReason()).isEqualTo(reason.name());
                assertThat(response.value().result()).isEqualTo("INCOMPLETE");
                assertThat(response.value().counts()).hasSize(reason==ValidationControlStore.StopReason.PROBLEM_LIMIT?1:0);
            }
        }
    }
    @Test void reportKeepsExactCountsAndFrozenScopeWithoutPromotingAConfigTerminalToPhysicalDrain(){
        var pool=new ValidationMetadataBudget();var reports=new Reports();var service=new ValidationReportService(reports,pool);
        try(var response=service.report(ID)){
            assertThat(pool.inUse()).isOne();var report=response.value();assertThat(report.result()).isEqualTo("COMPLETE_WITH_OBSERVATIONS");
            assertThat(report.counts()).singleElement().satisfies(count->{assertThat(count.source()).isEqualTo("9007199254740993");assertThat(count.target()).isEqualTo("9007199254740992");assertThat(count.difference()).isEqualTo("1");});
            assertThat(report.physicalDrain()).isEqualTo("UNKNOWN");assertThat(report.premiseVerifiedBySystem()).isFalse();assertThat(report.mappings()).hasSize(1);
        }
        assertThat(pool.inUse()).isZero();assertThat(reports.writes).isZero();
    }
    @Test void aCompletedFailedTableIsProjectedAsAnExecutionFailureWithoutAFalseCount(){
        var reports=new Reports();var original=reports.row;
        var failure=new ValidationTableFailure("orders",ValidationTableFailure.Side.TARGET,ValidationError.READ_FAILED.code(),"Table read failed");
        reports.row=new ValidationReports.Snapshot(original.admission(),original.specification(),true,ValidationRunState.COMPLETED,
                Instant.EPOCH,Instant.EPOCH,null,null,0,1,List.of(),List.of(failure));
        var service=new ValidationReportService(reports,new ValidationMetadataBudget());
        try(var response=service.report(ID)){
            var report=response.value();
            assertThat(report.result()).isEqualTo("COMPLETE_WITH_FAILURES");
            assertThat(report.counts()).isEmpty();
            assertThat(report.tableFailures()).singleElement().satisfies(item->{
                assertThat(item.mapping()).isEqualTo("orders");
                assertThat(item.side()).isEqualTo("TARGET");
                assertThat(item.failure().code()).isEqualTo(ValidationError.READ_FAILED.code());
                assertThat(item.failure().message()).isEqualTo("Table read failed");
            });
        }
    }
    @Test void missingExpiredOrIncompleteNeverAppearsAsACompletedIssueFreeReport(){
        var pool=new ValidationMetadataBudget();var reports=new Reports();var service=new ValidationReportService(reports,pool);
        var original=reports.row;reports.row=new ValidationReports.Snapshot(original.admission(),original.specification(),true,null,null,null,null,null,0,0,List.of());
        try(var response=service.report(ID)){assertThat(response.value().result()).isEqualTo("INCOMPLETE");}
        reports.row=null;try(var response=service.report(ID)){assertThat(response.value()).isNull();}
        try(var response=service.roots(ID,"0","10")){assertThat(response.value()).isNull();}
        reports.row=original;reports.expireDuringRoots=true;
        try(var response=service.roots(ID,"0","10")){assertThat(response.value()).isNull();}
        assertThat(pool.inUse()).isZero();
    }
    @Test void aBlockedOldReadKeepsItsFrameAgainstReplacementReadersUntilItActuallyReturns()throws Exception{
        var entered=new CountDownLatch(1);var release=new CountDownLatch(1);var pool=new ValidationMetadataBudget();
        var reports=new Reports(){@Override public Optional<Snapshot> find(Reference reference){entered.countDown();
            while(release.getCount()!=0)try{release.await();}catch(InterruptedException ignored){/* A store operation may ignore interruption. */}
            return super.find(reference);}};
        var old=new ValidationReportService(reports,pool);var next=new ValidationReportService(new Reports(),pool);
        try(var caller=Executors.newSingleThreadExecutor()){
            var running=caller.submit(()->old.report(ID));assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();
            var held=new ArrayList<ValidationReportService.Response<?>>();
            try{
                for(int index=0;index<3;index++)held.add(next.report(ID));assertThat(pool.inUse()).isEqualTo(4);
                assertThatThrownBy(()->next.report(ID)).isInstanceOf(TapstateException.class).hasMessageContaining("metadataFrames");
                release.countDown();try(var response=running.get(2,TimeUnit.SECONDS)){assertThat(response.value()).isNotNull();assertThat(pool.inUse()).isEqualTo(4);}
                assertThat(pool.inUse()).isEqualTo(3);
            }finally{release.countDown();held.forEach(ValidationReportService.Response::close);}
        }finally{release.countDown();}
        assertThat(pool.inUse()).isZero();
    }
    @Test void malformedPagingOrReferenceDoesNotTouchConfigAndNeverConsumesCapacity(){
        var reports=new Reports();var pool=new ValidationMetadataBudget();var service=new ValidationReportService(reports,pool);
        assertThatThrownBy(()->service.history("flow","task","0","21")).isInstanceOf(TapstateException.class);
        assertThatThrownBy(()->service.report(new ValidationReportService.Reference("flow","task",GENERATION.toString(),"01","run"))).isInstanceOf(TapstateException.class);
        assertThat(reports.reads).isZero();assertThat(pool.inUse()).isZero();
    }
    private static final class Definitions implements ValidationTaskStore {
        Snapshot value;
        boolean current = true;
        Definitions(ValidationReports.Snapshot report, Phase phase) {
            value = new Snapshot(report.admission().task(), 1, GENERATION, report.specification().task(),
                    Settings.defaults(ValidationMethod.COUNT, 0), 1, GENERATION, false,
                    new Mode(2, new Permission(report.admission(), phase)), new Mode(1, null));
        }
        public Page list(String pipeline, int offset, int limit) {
            return new Page(value == null ? List.of() : List.of(value), value == null ? 0 : 1, offset, limit);
        }
        public Optional<Snapshot> read(String pipeline, String task) { return Optional.ofNullable(value); }
        public Optional<Inputs> inputs(ValidationReportAdmission.Task task, long revision) {
            return current ? Optional.of(new Inputs(value, 1, Map.of("flow","a","source","b","target","c"))) : Optional.empty();
        }
        public Write create(Create input) { throw new AssertionError(); }
        public Write update(Update input) { throw new AssertionError(); }
        public ValidationReportAdmission.Closure close(ValidationReportAdmission.Task task) { throw new AssertionError(); }
    }

    @Test void healthReadsOnlyOneBoundedPageAndDoesNotTurnCountsIntoProof() {
        var target = new ViewCatalogService.HealthTarget(catalogView("target", "checked_orders"), "out");
        var reports = new Reports();
        var definitions = new Definitions(reports.row, ValidationTaskStore.Phase.CLOSED);
        var result = ViewHealth.read(target, definitions, reports, null);
        assertThat(result.state()).isEqualTo("OBSERVATIONS");
        assertThat(result.history()).singleElement().satisfies(run -> {
            assertThat(run.reference()).isEqualTo(ID);
            assertThat(run.sourceCount()).isEqualTo("9007199254740993");
            assertThat(run.targetCount()).isEqualTo("9007199254740992");
            assertThat(run.retainedObservations()).isNull();
        });
        assertThat(reports.reads).isOne();
        assertThat(reports.writes).isZero();
        definitions.current = false;
        assertThat(ViewHealth.read(target, definitions, reports, null).state()).isEqualTo("DEFINITION_CHANGED");
        definitions.value = null;
        assertThat(ViewHealth.read(target, definitions, reports, null).state()).isEqualTo("NOT_CONFIGURED");
        assertThat(reports.reads).isEqualTo(2);
    }

    @Test void missingReportAndUnconfirmedStartDoNotFallbackToCleanResults() {
        var target = new ViewCatalogService.HealthTarget(catalogView("target", "checked_orders"), "out");
        var reports = new Reports();
        var row = reports.row;
        reports.row = null;
        for (var phase : ValidationTaskStore.Phase.values()) {
            var result = ViewHealth.read(target, new Definitions(row, phase), reports, "task");
            assertThat(result.state()).isEqualTo(phase == ValidationTaskStore.Phase.OPEN
                    ? "START_UNCONFIRMED" : "REPORT_UNAVAILABLE");
            assertThat(result.history()).isEmpty();
            assertThat(result.attempt()).isEqualTo("run");
        }
    }

    private static ViewCatalogItem catalogView(String store, String collection) {
        return new ViewCatalogItem("flow:opaque", "view",
                new ViewCatalogItem.Location(store, null, collection), "flow", null, null, null, null);
    }

    @Test void directOutputBindingUsesElementAndDestinationEvenForViewKind() {
        var report = snapshot();
        var task = report.admission().task();
        var spec = report.specification().task();
        var view = catalogView("target", "checked_orders");
        var result = ViewHealthReportScope.resolve(view, "out", task, spec, report);
        assertThat(result.state()).isEqualTo(ViewHealthReportScope.State.OBSERVATIONS);
        assertThat(result.mappingId()).isEqualTo("orders");
        for (var other : List.of(catalogView("other", "checked_orders"), catalogView("target", "customers"))) {
            assertThat(ViewHealthReportScope.resolve(other, "out", task, spec, report).state())
                    .isEqualTo(ViewHealthReportScope.State.OUTPUT_NOT_COVERED);
        }
        assertThat(ViewHealthReportScope.resolve(view, "other", task, spec, report).mappingId()).isNull();
    }

    @Test void explicitDatabaseCannotMatchAnotherDatabaseWithTheSameCollection() {
        var row = snapshot();
        var old = row.specification().task();
        var target = new ValidationTaskSpec.Table("out", "target", "finance", null, "checked_orders", null, null);
        var mapping = new ValidationTaskSpec.Mapping("orders", ValidationTaskSpec.OutputKind.SYNC, "out",
                old.mappings().getFirst().source(), target, null);
        var spec = new ValidationRunSpec(new ValidationTaskSpec("flow", old.dependencyHashes(), 1,
                old.comparisonRulesVersion(), List.of(mapping)), ValidationMode.FULL, ValidationMethod.COUNT);
        var report = snapshot(spec);
        var task = report.admission().task();
        for (var db : List.of("finance", "other")) {
            var view = new ViewCatalogItem("opaque", "replica",
                    new ViewCatalogItem.Location("target", db, "checked_orders"), "flow", null, null, null, null);
            assertThat(ViewHealthReportScope.resolve(view, "out", task, spec.task(), report).state())
                    .isEqualTo(db.equals("finance") ? ViewHealthReportScope.State.OBSERVATIONS
                            : ViewHealthReportScope.State.OUTPUT_NOT_COVERED);
        }
    }

    @Test void foreignOrRecreatedTasksAndOldDefinitionsNeverSupplyCurrentMappings() {
        var report = snapshot();
        var task = report.admission().task();
        var spec = report.specification().task();
        var view = catalogView("target", "checked_orders");
        for (var other : List.of(new ValidationReportAdmission.Task("other", "flow", "task", GENERATION),
                new ValidationReportAdmission.Task("cluster", "flow", "task", UUID.randomUUID()),
                new ValidationReportAdmission.Task("cluster", "flow", "other", GENERATION))) {
            var result = ViewHealthReportScope.resolve(view, "out", other, spec, report);
            assertThat(result.state()).isEqualTo(ViewHealthReportScope.State.UNRELATED);
            assertThat(result.mappingId()).isNull();
        }
        var changed = new ValidationTaskSpec("flow", spec.dependencyHashes(), 2,
                spec.comparisonRulesVersion(), spec.mappings());
        assertThat(ViewHealthReportScope.resolve(view, "out", task, changed, report).state())
                .isEqualTo(ViewHealthReportScope.State.DEFINITION_CHANGED);
    }

    @Test void bindingRespectsPublicationAndMappingFailuresWithoutInferringFromRootCount() {
        var row = snapshot();
        var view = catalogView("target", "checked_orders");
        var task = row.admission().task();
        var spec = row.specification().task();
        for (var reason : ValidationControlStore.StopReason.values()) {
            var stopped = new ValidationReports.Snapshot(row.admission(), row.specification(), true,
                    ValidationRunState.STOPPED, Instant.EPOCH, Instant.EPOCH, null, null, 1000, 4000,
                    List.of(), List.of(), reason);
            var result = ViewHealthReportScope.resolve(view, "out", task, spec, stopped);
            boolean limited = reason == ValidationControlStore.StopReason.PROBLEM_LIMIT;
            assertThat(result.state()).isEqualTo(limited ? ViewHealthReportScope.State.PARTIAL
                    : ViewHealthReportScope.State.UNPUBLISHED);
            assertThat(result.mappingId()).isEqualTo(limited ? "orders" : null);
        }
        var failure = new ValidationTableFailure("orders", ValidationTableFailure.Side.TARGET,
                ValidationError.READ_FAILED.code(), "Read failed");
        var failed = new ValidationReports.Snapshot(row.admission(), row.specification(), true,
                ValidationRunState.COMPLETED, Instant.EPOCH, Instant.EPOCH, row.window(), null, 0, 1,
                List.of(), List.of(failure));
        assertThat(ViewHealthReportScope.resolve(view, "out", task, spec, failed).state())
                .isEqualTo(ViewHealthReportScope.State.MAPPING_FAILED);
    }

    private static ValidationReports.Snapshot snapshot(){
        var table=new ValidationTaskSpec.Table("source","source",null,null,"orders",null,null);var target=new ValidationTaskSpec.Table("out","target",null,null,"checked_orders",null,null);
        var spec=new ValidationRunSpec(new ValidationTaskSpec("flow",Map.of("flow","a".repeat(64),"source","b".repeat(64),"target","c".repeat(64)),1,"direct-full-v1",
                List.of(new ValidationTaskSpec.Mapping("orders",ValidationTaskSpec.OutputKind.SYNC,"out",table,target,null))),ValidationMode.FULL,ValidationMethod.COUNT);
        return snapshot(spec);
    }

    private static ValidationReports.Snapshot snapshot(ValidationRunSpec spec) {
        var task=new ValidationReportAdmission.Task("cluster","flow","task",GENERATION);var owner=new ValidationOwner("cluster","flow","node","boot",1,1,1);
        var identity=new ValidationRunIdentity(owner,"task","run",ValidationMode.FULL,spec.fingerprint(),1,"direct-full-v1");var start=new ValidationReportAdmission.Start(task,1,1,UUID.randomUUID().toString(),identity);
        var boundary=new ValidationCheckEvent.ReadBoundary("native-count","v1",Instant.EPOCH,Instant.EPOCH);
        return new ValidationReports.Snapshot(start,spec,true,ValidationRunState.COMPLETED,Instant.EPOCH,Instant.EPOCH,new ValidationReportMetadata.Window(Instant.EPOCH,Instant.EPOCH),null,0,1,
                List.of(new ValidationCountCheck(identity,"orders","out",9007199254740993L,9007199254740992L,boundary,boundary)));
    }
}
