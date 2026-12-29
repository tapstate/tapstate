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
        boolean truncated;
        Definitions(ValidationReports.Snapshot report, Phase phase) {
            value = new Snapshot(report.admission().task(), 1, GENERATION, report.specification().task(),
                    Settings.defaults(report.specification().method(), 0), 1, GENERATION, false,
                    new Mode(2, new Permission(report.admission(), phase)), new Mode(1, null));
        }
        public Page list(String pipeline, int offset, int limit) {
            return new Page(value == null ? List.of() : List.of(value), truncated ? 21 : (value == null ? 0 : 1), offset, limit);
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

    @Test void explicitTaskAndInventoryGapsNeverFallBackToAnotherOutput() {
        var reports = new Reports();
        var definitions = new Definitions(reports.row, ValidationTaskStore.Phase.CLOSED);
        var target = new ViewCatalogService.HealthTarget(catalogView("target", "customers"), "out");
        assertThat(ViewHealth.read(target, definitions, reports, null).state()).isEqualTo("NOT_COVERED");
        definitions.truncated = true;
        assertThat(ViewHealth.read(target, definitions, reports, null).state()).isEqualTo("PARTIAL_INVENTORY");
        assertThat(ViewHealth.read(target, definitions, reports, "task").state()).isEqualTo("TASK_UNAVAILABLE");
        assertThat(reports.reads).isZero();
        var active = new ViewCatalogService.HealthTarget(catalogView("target", "checked_orders"), "out");
        assertThat(ViewHealth.read(active, definitions, reports, "task").history()).hasSize(1);
        var original = definitions.value;
        definitions.value = new ValidationTaskStore.Snapshot(original.task(), 1, GENERATION, original.comparison(),
                original.settings(), 1, GENERATION, false, new ValidationTaskStore.Mode(1, null), original.incremental());
        assertThat(ViewHealth.read(active, definitions, reports, null).state()).isEqualTo("NOT_RUN");
    }

    private static ValidationRunSpec directComparison() {
        var base = snapshot().specification().task();
        var mapping = base.mappings().getFirst();
        var path = List.of(List.of("id"));
        var keyed = new ValidationTaskSpec.Mapping("orders", ValidationTaskSpec.OutputKind.SYNC, "out",
                mapping.source(), mapping.target(), ValidationTaskSpec.Keys.deferred("key", path, path));
        return new ValidationRunSpec(new ValidationTaskSpec("flow", base.dependencyHashes(), 1, "direct-full-v1",
                List.of(keyed)), ValidationMode.FULL, ValidationMethod.FULL_COLUMN);
    }

    private static final Instant END = Instant.EPOCH.plusSeconds(10);
    private static final ValidationReportMetadata.Window READ = new ValidationReportMetadata.Window(Instant.EPOCH, END);

    private static ValidationReports.Snapshot reportWithProof(long roots, ValidationReports.Confirmation proof,
            ValidationReports.MonitorWindow monitor) {
        var report = snapshot(directComparison());
        return new ValidationReports.Snapshot(report.admission(), report.specification(), true, ValidationRunState.COMPLETED,
                END, END, READ, null, roots, 1, List.of(), List.of(), null, Set.of(), null, proof, monitor);
    }

    @Test void changedDefinitionKeepsTheOriginalFullTotalsInHistoryOnly() {
        var reports = new Reports();
        var original = reportWithProof(0, null, null);
        var totals = new ValidationAggregate("orders", "out", 10, 10, 10, 0, 0, 0, 0, 0, 0);
        reports.row = new ValidationReports.Snapshot(original.admission(), original.specification(), true,
                ValidationRunState.COMPLETED, END, END, READ, null, 0, 4096, List.of(), List.of(), null,
                Set.of(), null, null, null, List.of(totals));
        var definitions = new Definitions(original, ValidationTaskStore.Phase.CLOSED);
        var prior = definitions.value;
        var spec = prior.comparison();
        var revised = new ValidationTaskSpec("flow", spec.dependencyHashes(), 2,
                spec.comparisonRulesVersion(), spec.mappings());
        definitions.value = new ValidationTaskStore.Snapshot(prior.task(), 2, UUID.randomUUID(), revised,
                prior.settings(), 1, GENERATION, false, prior.full(), prior.incremental());
        var target = new ViewCatalogService.HealthTarget(catalogView("target", "checked_orders"), "out", List.of(), END);
        var result = ViewHealth.read(target, definitions, reports, null);
        assertThat(result.state()).isEqualTo("DEFINITION_CHANGED");
        assertThat(result.history()).singleElement().satisfies(row -> {
            assertThat(row.aggregates()).isEqualTo(new ViewHealth.Aggregates("10", "10", "10", "0", "0", "0", "0", "0", "0", "0"));
            assertThat(row.revision()).isEqualTo("1");
            assertThat(row.scope()).isEqualTo("OBSERVATIONS");
            assertThat(row.reference()).isEqualTo(ID);
        });
    }

    @Test void currentWindowExpiresWithoutDiscardingOriginalEvidence() {
        var reports = new Reports();
        reports.row = reportWithProof(0, null, null);
        var definitions = new Definitions(reports.row, ValidationTaskStore.Phase.CLOSED);
        var view = catalogView("target", "checked_orders");
        var boundary = END.plus(Duration.ofDays(7));
        for (var now : List.of(END.minusMillis(1), END, boundary, boundary.plusMillis(1))) {
            var target = new ViewCatalogService.HealthTarget(view, "out", List.of(), now);
            var row = ViewHealth.read(target, definitions, reports, null).history().getFirst();
            assertThat(row.stale()).isEqualTo(now.isBefore(END) || now.isAfter(boundary));
            assertThat(row.reference()).isEqualTo(ID);
            assertThat(row.window().finishedAt()).isEqualTo(END.toString());
        }
    }

    @Test void completedRunKeepsSuccessfulOutputSeparateFromFailedSibling() {
        var base = directComparison().task();
        var first = base.mappings().getFirst();
        var second = new ValidationTaskSpec.Mapping("customers", ValidationTaskSpec.OutputKind.SYNC, "other",
                new ValidationTaskSpec.Table("source", "source", null, null, "customers", null, null),
                new ValidationTaskSpec.Table("other", "target", null, null, "other_customers", null, null), first.keys());
        var spec = new ValidationRunSpec(new ValidationTaskSpec("flow", base.dependencyHashes(), 1,
                base.comparisonRulesVersion(), List.of(second, first)), ValidationMode.FULL, ValidationMethod.FULL_COLUMN);
        var reports = new Reports();
        var totals = new ValidationAggregate("orders", "out", 6, 5, 4, 1, 0, 1, 0, 0, 0);
        var failure = new ValidationTableFailure("customers", ValidationTableFailure.Side.SOURCE,
                ValidationError.READ_FAILED.code(), "Read failed");
        reports.row = new ValidationReports.Snapshot(snapshot(spec).admission(), spec, true, ValidationRunState.COMPLETED,
                END, END, READ, null, 8, 4096, List.of(), List.of(failure), null, Set.of(), null, null, null, List.of(totals));
        var tasks = new Definitions(reports.row, ValidationTaskStore.Phase.CLOSED);
        var good = ViewHealth.read(new ViewCatalogService.HealthTarget(catalogView("target", "checked_orders"), "out"),
                tasks, reports, null).history().getFirst();
        assertThat(good.aggregates().matchedExpectedRoots()).isEqualTo("4");
        assertThat(good.retainedObservations()).isNull();
        var failed = ViewHealth.read(new ViewCatalogService.HealthTarget(catalogView("target", "other_customers"), "other"),
                tasks, reports, null).history().getFirst();
        assertThat(failed.measurementReason()).isEqualTo("MAPPING_FAILED");
        assertThat(failed.aggregates()).isNull();
    }

    @Test void healthUsesOnlyTheOriginalOutputTotalsAndDoesNotInferProofFromPerfectRatios() {
        var reports = new Reports();
        var target = new ViewCatalogService.HealthTarget(catalogView("target", "checked_orders"), "out");
        var original = reportWithProof(0, null, null);
        var definitions = new Definitions(original, ValidationTaskStore.Phase.CLOSED);
        reports.row = original;
        assertThat(ViewHealth.read(target, definitions, reports, null).history().getFirst().measurementReason())
                .isEqualTo("AGGREGATE_ABSENT");
        var samples = List.of(new ValidationAggregate("orders", "out", 100000, 99999, 99998, 0, 0, 1, 0, 0, 0),
                new ValidationAggregate("orders", "out", 10, 10, 10, 1, 0, 0, 0, 0, 0),
                new ValidationAggregate("orders", "out", 0, 0, 0, 1, 0, 0, 0, 0, 0),
                new ValidationAggregate("orders", "out", 2, 2, 1, 0, 1, 0, 0, 1, 0));
        for (var totals : samples) {
            reports.row = new ValidationReports.Snapshot(original.admission(), original.specification(), true,
                    ValidationRunState.COMPLETED, END, END, READ, null, totals.checkedRoots() - totals.matchedExpectedRoots(),
                    4096, List.of(), List.of(), null, Set.of(), null, null, null, List.of(totals));
            var result = ViewHealth.read(target, definitions, reports, null).history().getFirst();
            assertThat(result.confirmation()).isNull();
            assertThat(result.monitorWindow()).isNull();
            assertThat(result.aggregates().extraRoots()).isEqualTo(Long.toString(totals.extraRoots()));
            if (totals.expectedRoots() == 0) assertThat(result.measurementReason()).isEqualTo("EMPTY_SCOPE");
            else if (totals.duplicateTargetRoots() > 0) assertThat(result.measurementReason()).isEqualTo("INCOMPLETE_COMPARISON");
            else assertThat(result.measurementReason()).isNull();
            if (totals.expectedRoots() == 100000) assertThat(result.aggregates()).isEqualTo(
                    new ViewHealth.Aggregates("100000", "99999", "99998", "1", "0", "0", "1", "0", "0", "0"));
        }
        assertThat(reports.reads).isEqualTo(5);
        assertThat(reports.writes).isZero();
    }

    @Test void matchingWindowAndDirectDifferenceRemainDistinctAtTheReadBoundary() {
        var reports = new Reports();
        var target = new ViewCatalogService.HealthTarget(catalogView("target", "checked_orders"), "out");
        var window = new ValidationReports.MonitorWindow(Instant.EPOCH, END, 9, 12, 11, 1, 2);
        reports.row = reportWithProof(0, null, window);
        var definitions = new Definitions(reports.row, ValidationTaskStore.Phase.CLOSED);
        var monitor = ViewHealth.read(target, definitions, reports, null).history().getFirst();
        assertThat(monitor.monitorWindow()).isEqualTo(
                new ViewHealth.MonitorWindow(Instant.EPOCH.toString(), END.toString(), "9", "12", "11"));
        assertThat(monitor.confirmation()).isNull();
        var direct = new ValidationReports.Confirmation(Instant.EPOCH, END, 9, 1);
        reports.row = reportWithProof(1, direct, null);
        var confirmed = ViewHealth.read(target, definitions, reports, null).history().getFirst();
        assertThat(confirmed.confirmation()).isEqualTo(
                new ViewHealth.Confirmation(Instant.EPOCH.toString(), END.toString(), "9", "1"));
        assertThat(confirmed.retainedObservations()).isEqualTo("1");
        assertThat(confirmed.monitorWindow()).isNull();
        assertThatThrownBy(() -> reportWithProof(1, null, window)).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> reportWithProof(1, direct, window)).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> reportWithProof(0, direct, null)).isInstanceOf(TapstateException.class);
    }

    @Test void onlyCompatibleTotalsCanKeepTheOriginalConfirmationOrMonitorWindow() {
        var clean = new ValidationAggregate("orders", "out", 9, 9, 9, 0, 0, 0, 0, 0, 0);
        var extra = new ValidationAggregate("orders", "out", 8, 8, 8, 1, 0, 0, 0, 0, 0);
        var otherSize = new ValidationAggregate("orders", "out", 8, 8, 8, 0, 0, 0, 0, 0, 0);
        var confirmation = new ValidationReports.Confirmation(Instant.EPOCH, END, 9, 0);
        var monitor = new ValidationReports.MonitorWindow(Instant.EPOCH, END, 9, 12, 11, 1, 2);
        assertThat(measured(clean, confirmation, null).confirmation()).isNotNull();
        assertThat(measured(clean, null, monitor).monitorWindow()).isNotNull();
        for (var conflict : List.of(extra, otherSize)) {
            var observed = measured(conflict, null, monitor);
            assertThat(observed.monitorWindow()).isNull();
            assertThat(observed.aggregates()).isNotNull();
            var unconfirmed = measured(conflict, confirmation, null);
            assertThat(unconfirmed.confirmation()).isNull();
            assertThat(unconfirmed.aggregates()).isEqualTo(observed.aggregates());
        }
    }

    @Test void aggregatePublicationRequiresTheSameMethodRunAndOutput() {
        var direct = directComparison();
        var report = snapshot(direct).report();
        var counts = new ValidationAggregate("orders", "out", 1, 1, 1, 0, 0, 0, 0, 0, 0);
        var countOnly = snapshot();
        var otherMode = new ValidationRunIdentity(report.run().owner(), "task", "run", ValidationMode.INCREMENTAL,
                direct.fingerprint(), 1, "direct-full-v1");
        var incremental = new ValidationResultStore.Report(otherMode, 1);
        var original = new ValidationResultStore.AggregateWrite(report, direct, counts);
        assertThat(original.report()).isEqualTo(report);
        assertWrongScope(incremental, direct, counts);
        assertWrongScope(countOnly.report(), direct, counts);
        assertWrongScope(countOnly.report(), countOnly.specification(), counts);
        assertWrongScope(report, direct, new ValidationAggregate("customers", "out", 1, 1, 1, 0, 0, 0, 0, 0, 0));
        assertWrongScope(report, direct, new ValidationAggregate("orders", "elsewhere", 1, 1, 1, 0, 0, 0, 0, 0, 0));
    }

    private static void assertWrongScope(ValidationResultStore.Report report, ValidationRunSpec spec,
                                         ValidationAggregate counts) {
        assertThatExceptionOfType(TapstateException.class)
                .isThrownBy(() -> new ValidationResultStore.AggregateWrite(report, spec, counts))
                .satisfies(error -> {
                    assertThat(error.code()).isEqualTo(ValidationError.INVALID_CONTRACT);
                    assertThat(error.args()).containsEntry("field", "report.aggregateScope");
                });
    }

    @Test void partialOrUnfinishedReportsCannotCarryCompleteTotals() {
        var complete = ValidationRunState.COMPLETED;
        var failed = new ValidationReportMetadata.Failure(null, Map.of(), "ReadFailure", "Read failed", "source", true);
        assertUnpublishable(false, null, READ, null, null);
        assertUnpublishable(true, ValidationRunState.STOPPED, READ, null, null);
        assertUnpublishable(true, complete, READ, failed, null);
        assertUnpublishable(true, complete, READ, null, ValidationControlStore.StopReason.PROBLEM_LIMIT);
        assertUnpublishable(true, complete, null, null, null);
        assertUnpublishable(true, complete, new ValidationReportMetadata.Window(Instant.EPOCH, null), null, null);
    }

    private static void assertUnpublishable(boolean closed, ValidationRunState terminal,
            ValidationReportMetadata.Window window, ValidationReportMetadata.Failure failure,
            ValidationControlStore.StopReason stopReason) {
        var spec = directComparison();
        var admission = snapshot(spec).admission();
        var totals = List.of(new ValidationAggregate("orders", "out", 9, 9, 9, 0, 0, 0, 0, 0, 0));
        var finished = terminal == null ? null : END;
        List<ValidationCountCheck> counts = List.of();
        List<ValidationTableFailure> failures = List.of();
        Set<String> generated = Set.of();
        assertThatExceptionOfType(TapstateException.class)
                .isThrownBy(() -> new ValidationReports.Snapshot(admission, spec, closed, terminal,
                        finished, finished, window, failure, 0, 4096, counts, failures, stopReason,
                        generated, null, null, null, totals))
                .satisfies(error -> {
                    assertThat(error.code()).isEqualTo(ValidationError.INVALID_CONTRACT);
                    assertThat(error.args()).containsEntry("field", "report.aggregateWindow");
                });
    }

    @Test void duplicateTargetOnlyKeyWithholdsPercentagesEvenWhenEveryExpectedRootMatches() {
        var totals = new ValidationAggregate("orders", "out", 1, 1, 1, 1, 1, 0, 0, 0, 0);
        var result = measured(totals, null, null);
        assertThat(result.aggregates().extraRoots()).isEqualTo("1");
        assertThat(result.aggregates().duplicateTargetRoots()).isEqualTo("1");
        assertThat(result.aggregates().uncomparedRoots()).isEqualTo("0");
        assertThat(result.measurementReason()).isEqualTo("INCOMPLETE_COMPARISON");
    }

    @Test void incompleteAndForeignMeasurementsNeverBecomeCleanRatios() {
        var unsettled = new ValidationAggregate("orders", "out", 1, 1, 1, 0, 0, 0, 0, 0, 1);
        var problem = new ValidationAggregate("orders", "out", 1, 0, 0, 0, 0, 0, 1, 0, 0);
        for (var counts : List.of(unsettled, problem)) {
            assertThat(measured(counts, null, null).measurementReason()).isEqualTo("INCOMPLETE_COMPARISON");
        }
        var otherMapping = new ValidationAggregate("customers", "out", 1, 1, 1, 0, 0, 0, 0, 0, 0);
        var otherOutput = new ValidationAggregate("orders", "elsewhere", 1, 1, 1, 0, 0, 0, 0, 0, 0);
        for (var counts : List.of(otherMapping, otherOutput)) {
            var result = measured(counts, null, null);
            assertThat(result.aggregates()).isNull();
            assertThat(result.measurementReason()).isEqualTo("AGGREGATE_ABSENT");
        }
    }

    private static ViewHealth.Run measured(ValidationAggregate aggregate, ValidationReports.Confirmation proof,
                                           ValidationReports.MonitorWindow monitor) {
        var report = snapshot(directComparison());
        var row = new ValidationReports.Snapshot(report.admission(), report.specification(), true,
                ValidationRunState.COMPLETED, END, END, READ, null, 0, 4096, List.of(), List.of(), null,
                Set.of(), null, proof, monitor, List.of(aggregate));
        var target = new ViewCatalogService.HealthTarget(catalogView("target", "checked_orders"), "out", List.of(), END);
        var tasks = new Definitions(row, ValidationTaskStore.Phase.CLOSED);
        return ViewHealth.project(target, tasks.value, row);
    }

    @Test void evidenceIsRestrictedToACompletedFullColumnScanInsideItsReadingInterval() {
        var spec = directComparison();
        var complete = ValidationRunState.COMPLETED;
        var monitor = new ValidationReports.MonitorWindow(Instant.EPOCH, END, 9, 12, 11, 1, 2);
        assertThat(monitor.applies(spec, complete, READ)).isTrue();
        assertThat(monitor.applies(snapshot().specification(), complete, READ)).isFalse();
        assertThat(monitor.applies(spec, ValidationRunState.STOPPED, READ)).isFalse();
        assertThat(monitor.applies(spec, complete, null)).isFalse();
        assertThat(monitor.applies(spec, complete, new ValidationReportMetadata.Window(Instant.EPOCH, null))).isFalse();
        assertThat(monitor.applies(spec, complete, new ValidationReportMetadata.Window(Instant.EPOCH.plusMillis(1), END))).isFalse();
        assertThat(monitor.applies(spec, complete, new ValidationReportMetadata.Window(Instant.EPOCH, END.minusMillis(1)))).isFalse();
    }

    @Test void malformedEvidenceCannotAuthorizeVerification() {
        var start = Instant.EPOCH;
        for (var times : List.of(new Instant[]{null, END}, new Instant[]{start, null}, new Instant[]{END, start})) {
            assertThatThrownBy(() -> new ValidationReports.MonitorWindow(times[0], times[1], 1, 1, 1, 1, 2))
                    .isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> new ValidationReports.Confirmation(times[0], times[1], 1, 0))
                    .isInstanceOf(TapstateException.class);
        }
        assertThatThrownBy(() -> new ValidationReports.Confirmation(start, END, 1, -1)).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> new ValidationReports.Confirmation(start, END, 1, 2)).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> new ValidationReports.MonitorWindow(start, start, 1, 1, 1, 1, 2)).isInstanceOf(TapstateException.class);
        for (int field = 0; field < 5; field++) {
            long[] values = {1, 1, 1, 1, 2};
            values[field] = field < 3 ? -1 : 0;
            assertThatThrownBy(() -> new ValidationReports.MonitorWindow(start, END,
                    values[0], values[1], values[2], values[3], values[4])).isInstanceOf(TapstateException.class);
        }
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
