package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.probe.*;
import io.tapstate.spi.store.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

class ValidationConfigurationServiceTest {
    private static final Clock CLOCK=Clock.fixed(Instant.parse("2026-10-29T00:00:00Z"),ZoneOffset.UTC);
    private static final UUID GENERATION=UUID.randomUUID();
    private static ValidationConfigurationService.Input input(String revision){return new ValidationConfigurationService.Input("flow","task",GENERATION.toString(),revision,"COUNT",
            List.of(new ValidationConfigurationService.Choice("orders","out","source","orders")),Map.of());}
    private static ValidationTaskSpec comparison(String hash){return new ValidationTaskSpec("flow",Map.of("flow",hash,"source","b".repeat(64),"target","c".repeat(64)),1,"direct-full-v1",
            List.of(new ValidationTaskSpec.Mapping("orders",ValidationTaskSpec.OutputKind.SYNC,"out",new ValidationTaskSpec.Table("source","source",null,null,"orders",null,null),
                    new ValidationTaskSpec.Table("out","target",null,null,"checked_orders",null,null),null)));}
    private static class Store implements ValidationTaskStore {
        Snapshot current;int creates,updates;
        @Override public ValidationReportAdmission.Closure closeIfCurrent(Snapshot observed,long revision){return close(observed.task());}
        @Override public Optional<Snapshot> read(String pipeline,String task){return Optional.ofNullable(current);}
        @Override public Write create(Create command){creates++;return Write.APPLIED;}
        @Override public Created createFresh(FreshCreate command){
            var generation=UUID.randomUUID();var outcome=create(new Create(new ValidationReportAdmission.Task("cluster",command.pipelineId(),command.taskId(),generation),command.comparison(),command.settings(),command.commandId()));
            return new Created(outcome,generation);
        }
        @Override public Write update(Update command){updates++;return Write.APPLIED;}
        @Override public ValidationReportAdmission.Closure close(ValidationReportAdmission.Task task){throw new AssertionError("close not called");}
    }
    private static ValidationConfigurationService service(Store store,Probe probe,AuditStore audit,
            ValidationOperation.Context context,
            java.util.function.Function<ValidationTaskStore.Snapshot,ValidationOperation.OwnerLease> leases,
            ValidationReports reports,ValidationStopProbe stops){
        return service(store, probe, audit, context, leases, reports, stops, null);
    }
    private static ValidationConfigurationService service(Store store,Probe probe,AuditStore audit,
            ValidationOperation.Context context,
            java.util.function.Function<ValidationTaskStore.Snapshot,ValidationOperation.OwnerLease> leases,
            ValidationReports reports,ValidationStopProbe stops,
            java.util.function.Predicate<ValidationReportAdmission.Start> closedDrain){
        return new ValidationConfigurationService("cluster",store,probe,new ValidationSchedule.Calculator(){
            @Override public ValidationSchedule.Preview preview(ValidationSchedule schedule,Instant base,long revision,ValidationSchedule.SearchBudget budget){throw new AssertionError("no schedule");}
            @Override public Instant nextAfter(ValidationSchedule schedule,Instant after,ValidationSchedule.SearchBudget budget){throw new AssertionError("no scheduler");}
        },new AuditGate(audit,CLOCK),CLOCK,new ValidationConfigurationService.Dependencies(
                context,ValidationScheduleObservations.EMPTY,leases,reports,stops,closedDrain));
    }
    private static final class Probe implements ValidationEvaluationProbe {
        ValidationEvaluation.Request last;
        int calls,closes;boolean active;String fingerprint="a".repeat(64);ValidationTaskSpec spec=comparison("a".repeat(64));
        @Override public ValidationEvaluation evaluate(ValidationEvaluation.Request request){
            last=request;calls++;active=true;
            assertThat(request.previous()).satisfiesAnyOf(value->assertThat(value).isNull(),value->assertThat(value.pipelineId()).isEqualTo("flow"));
            return new ValidationEvaluation(){
                @Override public View view(){requireCurrent();return new View("COUNT","9007199254740993","1",fingerprint,List.of(),"INITIAL_SYNC_FINISHED_AND_BOTH_SIDES_STABLE","READ_OBSERVATIONS_NO_COMMON_TIME_SNAPSHOT",null);}
                @Override public Optional<ValidationTaskSpec> comparison(){requireCurrent();return Optional.of(spec);}
                @Override public UUID parentGeneration(){requireCurrent();return UUID.fromString("00000000-0000-0000-0000-000000000001");}
                @Override public void requireCurrent(){assertThat(active).isTrue();}
                @Override public void close(){active=false;closes++;}
            };
        }
    }
    private static ValidationConfigurationService service(Store store,ValidationEvaluationProbe probe,AuditStore audit){
        return service(store,probe,audit,ignored->ValidationOperation.OwnerLease.UNKNOWN);
    }
    private static ValidationConfigurationService service(Store store,ValidationEvaluationProbe probe,AuditStore audit,
            java.util.function.Function<ValidationTaskStore.Snapshot,ValidationOperation.OwnerLease> leases){
        return new ValidationConfigurationService("cluster",store,probe,new ValidationSchedule.Calculator(){
            @Override public ValidationSchedule.Preview preview(ValidationSchedule schedule,Instant base,long revision,ValidationSchedule.SearchBudget budget){throw new AssertionError("no schedule");}
            @Override public Instant nextAfter(ValidationSchedule schedule,Instant after,ValidationSchedule.SearchBudget budget){throw new AssertionError("no scheduler");}
        },new AuditGate(audit,CLOCK),CLOCK,null,ValidationScheduleObservations.EMPTY,leases);
    }
    @Test void onlyAnExistingReadOnlySelectionMayWaitForMaintenance() {
        var probe = new Probe();
        var store = new Store();
        var service = service(store, probe, ignored -> {});
        var command = UUID.randomUUID();
        var task = new ValidationReportAdmission.Task("cluster", "flow", "task", GENERATION);
        var mode = new ValidationTaskStore.Mode(1, null);
        var basis = input("1");
        var read = new ValidationConfigurationService.Input("flow", "task", GENERATION.toString(), "1",
                "COUNT", basis.mappings(), Map.of(), false);
        store.current = new ValidationTaskStore.Snapshot(task, 1, command, probe.spec,
                ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT, 0), 1, command, false, mode, mode);
        try (var evaluated = service.evaluate(read)) {
            assertThat(probe.last.savedRead()).isTrue();
            assertThat(probe.last.inspectMetadata()).isFalse();
        }
        try (var evaluated = service.evaluate(basis)) {
            assertThat(probe.last.savedRead()).isFalse();
            assertThat(probe.last.inspectMetadata()).isTrue();
        }
        service.save("operator", new ValidationConfigurationService.Save(input("0"), probe.fingerprint,
                command.toString(), 10, null, false));
        assertThat(probe.last.inspectMetadata()).isFalse();
        assertThat(probe.last.savedRead()).isFalse();
        assertThat(probe.calls).isEqualTo(3);
    }

    @Test void projectionKeepsLeaseUntilConsumerFinishesAndPreservesExactWireRevision(){
        var probe=new Probe();var store=new Store();var service=service(store,probe,ignored->{});
        var evaluated=service.evaluate(input("0"));assertThat(probe.active).isTrue();assertThat(evaluated.view().configurationRevision()).isEqualTo("9007199254740993");
        assertThat(evaluated.view().comparisonFingerprint()).isEqualTo(probe.spec.fingerprint()).isNotEqualTo(evaluated.view().fingerprint());
        assertThat(store.creates+store.updates).isZero();evaluated.close();assertThat(probe.active).isFalse();assertThat(probe.closes).isOne();
    }
    @Test void saveReevaluatesRatherThanAcceptingClientFingerprintAsAuthority(){
        var probe=new Probe();var store=new Store();var audits=new ArrayList<AuditRecord>();var service=service(store,probe,audits::add);
        var command=new ValidationConfigurationService.Save(input("0"),"a".repeat(64),UUID.randomUUID().toString(),10,null,false);
        try(var first=service.evaluate(command.input())){assertThat(first.view().fingerprint()).isEqualTo(command.fingerprint());}
        probe.fingerprint="d".repeat(64);probe.spec=comparison("d".repeat(64));
        assertThat(service.save("alice",command).outcome()).isEqualTo("CONFLICT");assertThat(store.creates).isZero();assertThat(probe.calls).isEqualTo(2);assertThat(probe.active).isFalse();
        assertThat(audits).singleElement().satisfies(record->{assertThat(record.operationId()).isEqualTo("validation.save");assertThat(record.principal()).isEqualTo("alice");});
    }
    @Test void aChangedKeyDomainConflictsOnSaveWithoutHidingOtherEvaluationFailures() {
        var store = new Store();
        var original = input("0");
        var changed = new ValidationConfigurationService.Input("flow", "task", GENERATION.toString(), "0",
                "UNIQUE_KEY", original.mappings(), Map.of("orders", new ValidationConfigurationService.Confirmation(
                        UUID.randomUUID().toString(), List.of(new ValidationConfigurationService.Pair("id", "payload")))));
        var save = new ValidationConfigurationService.Save(changed, "a".repeat(64), UUID.randomUUID().toString(), 10, null, false);
        var mismatch = new TapstateException(ValidationError.RULE_UNSUPPORTED,
                Map.of("node", "orders", "field", "id", "rule", "key-domain-mismatch"), null);
        var service = service(store, request -> { throw mismatch; }, ignored -> {});
        assertThatThrownBy(() -> service.evaluate(changed)).isSameAs(mismatch);
        var refused = service.save("alice", save);
        assertThat(refused.outcome()).isEqualTo("CONFLICT");
        assertThat(refused.finding().code()).isEqualTo(mismatch.code().code());
        assertThat(refused.finding().params()).containsEntry("node", "orders").containsEntry("field", "id");
        var other = new TapstateException(ValidationError.RULE_UNSUPPORTED,
                Map.of("node", "orders", "field", "id", "rule", "field-model-unknown"), null);
        var unrelated = service(store, request -> { throw other; }, ignored -> {});
        assertThatThrownBy(() -> unrelated.save("alice", save)).isSameAs(other);
        assertThat(store.creates + store.updates).isZero();
    }

    @Test void failedAuditNeverInvokesMetadataOrConfigMutation(){
        var probe=new Probe();var store=new Store();var service=service(store,probe,ignored->{throw new IllegalStateException("audit unavailable");});
        assertThatThrownBy(()->service.save("alice",new ValidationConfigurationService.Save(input("0"),"a".repeat(64),UUID.randomUUID().toString(),10,null,false)))
                .isInstanceOf(TapstateException.class).hasMessageContaining("TS0210015");
        assertThat(probe.calls).isZero();assertThat(store.creates+store.updates).isZero();
    }
    @Test void saveUsesOneAdmittedEvaluationAndOriginalStoreWrite(){
        var store=new Store(){@Override public Write create(Create command){assertThat(command.settings().full().maxConcurrentTables()).isOne();return super.create(command);}};
        var probe=new Probe();var service=service(store,probe,ignored->{});
        assertThat(service.save("alice",new ValidationConfigurationService.Save(input("0"),probe.fingerprint,UUID.randomUUID().toString(),10,null,false)).outcome()).isEqualTo("APPLIED");
        assertThat(store.creates).isOne();assertThat(probe.calls).isOne();assertThat(probe.active).isFalse();
    }
    @Test void aNewClientCannotChooseTheStoredTaskLifetime(){
        var chosen=new java.util.concurrent.atomic.AtomicReference<UUID>();
        var store=new Store(){@Override public Write create(Create command){chosen.set(command.task().generation());return super.create(command);}};
        var probe=new Probe();var service=service(store,probe,ignored->{});
        service.save("alice",new ValidationConfigurationService.Save(input("0"),probe.fingerprint,UUID.randomUUID().toString(),10,null,false));
        assertThat(chosen.get()).isNotNull().isNotEqualTo(GENERATION);
    }
    @Test void disablingDoesNotEvaluateConnectorsAndReturnsOnlyTheOriginalOffReceipt(){
        var probe=new Probe();var calls=new java.util.concurrent.atomic.AtomicInteger();var audits=new ArrayList<AuditRecord>();
        var store=new Store(){@Override public Write disableSchedule(DisableSchedule command){calls.incrementAndGet();return Write.APPLIED;}};
        var service=service(store,probe,audits::add);var command=UUID.randomUUID().toString();
        var result=service.disable("alice",new ValidationConfigurationService.Disable("flow","task",GENERATION.toString(),"7",command));
        assertThat(result.outcome()).isEqualTo("APPLIED");assertThat(result.receiptRevision()).isEqualTo("8");assertThat(result.scheduleEnabled()).isFalse();
        assertThat(probe.calls).isZero();assertThat(calls).hasValue(1);assertThat(audits).singleElement().satisfies(value->assertThat(value.operationId()).isEqualTo("validation.schedule-disable"));
    }
    @Test void taskReadReturnsTheExactStoredOperatorKeyConfirmation() {
        var store = new Store();
        var probe = new Probe();
        var confirmation = UUID.randomUUID().toString();
        var hash = "a".repeat(64);
        var sourceKey = new ValidationKeyBinding.Component(List.of("_id"), ValidationKey.Kind.EXACT_NUMBER, Set.of());
        var targetKey = new ValidationKeyBinding.Component(List.of("order_id"), ValidationKey.Kind.EXACT_NUMBER, Set.of());
        var operator = new ValidationOperatorBinding(
                new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.ORDERED_SCAN, List.of(sourceKey), hash, hash),
                new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.ORDERED_SCAN, List.of(targetKey), hash, hash),
                List.of(new ValidationOperatorBinding.Component(ValidationOperatorBinding.Origin.FIELD, null, sourceKey)),
                List.of(), List.of(new ValidationOperatorBinding.Rule("assemble", "NEST", confirmation, hash)));
        var base = comparison(hash);
        var original = base.mappings().getFirst();
        var comparison = new ValidationTaskSpec(base.pipelineId(), base.dependencyHashes(), 1, "operator-full-v1",
                List.of(new ValidationTaskSpec.Mapping(original.mappingId(), original.outputKind(), original.outputId(),
                        original.source(), original.target(), null, operator)));
        var task = new ValidationReportAdmission.Task("cluster", "flow", "task", GENERATION);
        var expected = new ValidationConfigurationService.Key(confirmation,
                List.of(new ValidationConfigurationService.SavedPair(List.of("_id"), List.of("order_id"))));
        for (var method : List.of(ValidationMethod.UNIQUE_KEY, ValidationMethod.FULL_COLUMN)) {
            store.current = new ValidationTaskStore.Snapshot(task, 1, UUID.randomUUID(), comparison,
                    ValidationTaskStore.Settings.defaults(method, 0), 1, UUID.randomUUID(), false,
                    new ValidationTaskStore.Mode(1, null), new ValidationTaskStore.Mode(1, null));
            var read = service(store, probe, ignored -> {}).read("flow", "task").orElseThrow();
            assertThat(read.mappings().getFirst().keys()).isEqualTo(expected);
            assertThat(read.comparisonFingerprint()).isEqualTo(comparison.fingerprint());
        }
        assertThat(store.creates + store.updates + probe.calls).isZero();
    }

    @Test void taskReadRetainsAnOriginalPermissionAcrossDefinitionChangesWithoutExecutingMetadata(){
        var store=new Store();var probe=new Probe();var comparison=comparison("a".repeat(64));
        var task=new ValidationReportAdmission.Task("cluster","flow","task",GENERATION);var owner=new ValidationOwner("cluster","flow","node","boot",1,1,1);
        var spec=new ValidationRunSpec(comparison,ValidationMode.FULL,ValidationMethod.COUNT);var run=new ValidationRunIdentity(owner,"task","original",ValidationMode.FULL,spec.fingerprint(),1,comparison.comparisonRulesVersion());
        var start=new ValidationReportAdmission.Start(task,1,1,UUID.randomUUID().toString(),run);
        store.current=new ValidationTaskStore.Snapshot(task,2,UUID.randomUUID(),comparison,ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT,0),1,UUID.randomUUID(),false,
                new ValidationTaskStore.Mode(2,new ValidationTaskStore.Permission(start,ValidationTaskStore.Phase.OPEN)),new ValidationTaskStore.Mode(1,null));
        var read=service(store,probe,ignored->{}).read("flow","task").orElseThrow();
        assertThat(read.comparisonFingerprint()).isEqualTo(comparison.fingerprint());
        assertThat(read.revision()).isEqualTo("2");assertThat(read.permission().revision()).isEqualTo("1");assertThat(read.permission().sequence()).isEqualTo("1");
        assertThat(read.permission().command()).isEqualTo(start.commandId());assertThat(read.permission().phase()).isEqualTo("OPEN");assertThat(probe.calls).isZero();
        assertThat(read.permission().ownerLease()).isEqualTo(ValidationOperation.OwnerLease.UNKNOWN);
        for(var lease:ValidationOperation.OwnerLease.values()){
            var service=service(store,probe,ignored->{},snapshot->{assertThat(snapshot).isSameAs(store.current);return lease;});
            var observed=service.read("flow","task").orElseThrow();
            assertThat(observed.permission().ownerLease()).isEqualTo(lease);
            assertThat(observed.permission().command()).isEqualTo(start.commandId());
            assertThat(observed.permission().revision()).isEqualTo("1");assertThat(observed.revision()).isEqualTo("2");
        }
        assertThat(store.creates+store.updates+probe.calls).isZero();
    }
    @Test void malformedScheduleInputsAreCodedRefusals(){
        var probe=new Probe();var store=new Store();var service=service(store,probe,ignored->{});
        assertThatThrownBy(()->service.preview(null,"1")).isInstanceOf(TapstateException.class);
        assertThatThrownBy(()->service.preview(new ValidationConfigurationService.Schedule("INTERVAL","1","MINUTES","bad-date",null,"Asia/Shanghai"),"1"))
                .isInstanceOf(TapstateException.class);
    }
    @Test void malformedAndNumericWireInputsDoNotReachMetadata(){
        var probe=new Probe();var store=new Store();var service=service(store,probe,ignored->{});
        for(var revision:List.of("01","-1","1.0","9223372036854775808"))assertThatThrownBy(()->service.evaluate(input(revision))).isInstanceOf(TapstateException.class);
        assertThat(probe.calls).isZero();
    }
    @Test void listProjectsPageWithBatchLatestReportsAndMemoizedOwnerLeases(){
        var comparison=comparison("a".repeat(64));
        var keyParts=List.of(new ValidationKeyBinding.Component(List.of("id"),ValidationKey.Kind.EXACT_NUMBER,Set.of("number")));
        var rowComparison=new ValidationTaskSpec("flow",Map.of("flow","a".repeat(64),"source","b".repeat(64),"target","c".repeat(64)),1,"direct-full-v1",
                List.of(new ValidationTaskSpec.Mapping("orders",ValidationTaskSpec.OutputKind.SYNC,"out",
                        new ValidationTaskSpec.Table("source","source",null,null,"orders","m1","c1"),
                        new ValidationTaskSpec.Table("out","target",null,null,"checked_orders","m1","c1"),
                        new ValidationTaskSpec.Keys(UUID.randomUUID().toString(),keyParts,keyParts))));
        var owner=new ValidationOwner("cluster","flow","node","boot",1,1,1);
        var genA=UUID.randomUUID();var genB=UUID.randomUUID();
        var taskA=new ValidationReportAdmission.Task("cluster","flow","count-check",genA);
        var taskB=new ValidationReportAdmission.Task("cluster","flow","row-check",genB);
        var spec=new ValidationRunSpec(comparison,ValidationMode.FULL,ValidationMethod.COUNT);
        var rowSpec=new ValidationRunSpec(rowComparison,ValidationMode.FULL,ValidationMethod.FULL_COLUMN);
        var runA=new ValidationRunIdentity(owner,"count-check","run-a",ValidationMode.FULL,spec.fingerprint(),1,comparison.comparisonRulesVersion());
        var runB=new ValidationRunIdentity(owner,"row-check","run-b",ValidationMode.FULL,rowSpec.fingerprint(),1,rowComparison.comparisonRulesVersion());
        var snapA=new ValidationTaskStore.Snapshot(taskA,1,UUID.randomUUID(),comparison,ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT,10),1,UUID.randomUUID(),false,
                new ValidationTaskStore.Mode(2,new ValidationTaskStore.Permission(new ValidationReportAdmission.Start(taskA,1,1,UUID.randomUUID().toString(),runA),ValidationTaskStore.Phase.OPEN)),
                new ValidationTaskStore.Mode(1,null));
        var snapB=new ValidationTaskStore.Snapshot(taskB,1,UUID.randomUUID(),rowComparison,ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN,10),1,UUID.randomUUID(),false,
                new ValidationTaskStore.Mode(2,new ValidationTaskStore.Permission(new ValidationReportAdmission.Start(taskB,1,1,UUID.randomUUID().toString(),runB),ValidationTaskStore.Phase.OPEN)),
                new ValidationTaskStore.Mode(1,null));
        var includeClosedSeen=new ArrayList<Boolean>();
        var store=new Store(){
            @Override public Page list(String pipeline,int offset,int limit,boolean includeClosed){
                includeClosedSeen.add(includeClosed);
                return new Page(List.of(snapA,snapB),2,offset,limit);
            }
        };
        var reportCalls=new AtomicInteger();
        var reports=new ValidationReports(){
            @Override public Page<Summary> history(String pipeline,String task,ValidationMode mode,Paging page){throw new AssertionError("per-row history forbidden");}
            @Override public Map<String,Summary> latestSummaries(String pipeline,Collection<String> taskIds,ValidationMode mode){
                reportCalls.incrementAndGet();
                assertThat(taskIds).containsExactly("count-check","row-check");
                return Map.of("count-check",new Summary(new Reference("flow","count-check",ValidationMode.FULL,"run-a",genA,1),
                        ValidationMethod.COUNT,true,ValidationRunState.COMPLETED,Instant.EPOCH,Instant.EPOCH.plusSeconds(5),null,0,128,3,1));
            }
            @Override public Optional<Snapshot> find(Reference reference){throw new AssertionError("unused");}
            @Override public Page<RootSummary> roots(Reference reference,Paging page){throw new AssertionError("unused");}
            @Override public Optional<RootDetail> root(Reference reference,String hash){throw new AssertionError("unused");}
            @Override public Mirror mirror(TerminalMirror command){throw new AssertionError("unused");}
            @Override public Mirror observe(Observation command){throw new AssertionError("unused");}
            @Override public Cleanup retain(Retention command){throw new AssertionError("unused");}
        };
        var leaseCalls=new AtomicInteger();
        var service=service(store,new Probe(),ignored->{},null,snapshot->{leaseCalls.incrementAndGet();return ValidationOperation.OwnerLease.LIVE;},reports,null);
        var page=service.list("flow","0","20",false);
        assertThat(includeClosedSeen).containsExactly(false);
        assertThat(page.total()).isEqualTo("2");
        assertThat(page.items()).hasSize(2);
        assertThat(page.items().getFirst().task().taskId()).isEqualTo("count-check");
        assertThat(page.items().getFirst().latestReport()).satisfies(latest->{
            assertThat(latest.runId()).isEqualTo("run-a");
            assertThat(latest.terminal()).isEqualTo("COMPLETED");
            assertThat(latest.countedTables()).isEqualTo("3");
            assertThat(latest.mismatchedTables()).isEqualTo("1");
        });
        assertThat(page.items().getLast().latestReport()).isNull();
        assertThat(reportCalls).hasValue(1);
        assertThat(leaseCalls).as("same owner memoized across rows in one list call").hasValue(1);
        assertThatThrownBy(()->service.list("flow","0","21",false)).isInstanceOf(TapstateException.class);
        assertThatThrownBy(()->service.list("flow","1025","10",false)).isInstanceOf(TapstateException.class);
    }
    @Test void listMasksCountsForHiddenTerminalReports(){
        var comparison=comparison("a".repeat(64));
        var genFailed=UUID.randomUUID();
        var genStopped=UUID.randomUUID();
        var snapFailed=new ValidationTaskStore.Snapshot(new ValidationReportAdmission.Task("cluster","flow","failed-task",genFailed),1,UUID.randomUUID(),comparison,
                ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT,10),1,UUID.randomUUID(),false,new ValidationTaskStore.Mode(1,null),new ValidationTaskStore.Mode(1,null));
        var snapStopped=new ValidationTaskStore.Snapshot(new ValidationReportAdmission.Task("cluster","flow","stopped-task",genStopped),1,UUID.randomUUID(),comparison,
                ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT,10),1,UUID.randomUUID(),false,new ValidationTaskStore.Mode(1,null),new ValidationTaskStore.Mode(1,null));
        var store=new Store(){
            @Override public Page list(String pipeline,int offset,int limit,boolean includeClosed){
                return new Page(List.of(snapFailed,snapStopped),2,offset,limit);
            }
        };
        var reports=new ValidationReports(){
            @Override public Page<Summary> history(String pipeline,String task,ValidationMode mode,Paging page){throw new AssertionError("unused");}
            @Override public Map<String,Summary> latestSummaries(String pipeline,Collection<String> taskIds,ValidationMode mode){
                return Map.of(
                        "failed-task",new Summary(new Reference("flow","failed-task",ValidationMode.FULL,"run-f",genFailed,1),
                                ValidationMethod.COUNT,true,ValidationRunState.FAILED,Instant.EPOCH,Instant.EPOCH.plusSeconds(2),null,7,128,3,2),
                        "stopped-task",new Summary(new Reference("flow","stopped-task",ValidationMode.FULL,"run-s",genStopped,1),
                                ValidationMethod.COUNT,true,ValidationRunState.STOPPED,Instant.EPOCH,Instant.EPOCH.plusSeconds(3),null,5,128,2,1,
                                io.tapstate.spi.store.ValidationControlStore.StopReason.MANUAL));
            }
            @Override public Optional<Snapshot> find(Reference reference){throw new AssertionError("unused");}
            @Override public Page<RootSummary> roots(Reference reference,Paging page){throw new AssertionError("unused");}
            @Override public Optional<RootDetail> root(Reference reference,String hash){throw new AssertionError("unused");}
            @Override public Mirror mirror(TerminalMirror command){throw new AssertionError("unused");}
            @Override public Mirror observe(Observation command){throw new AssertionError("unused");}
            @Override public Cleanup retain(Retention command){throw new AssertionError("unused");}
        };
        var page=service(store,new Probe(),ignored->{},null,ignored->ValidationOperation.OwnerLease.UNKNOWN,reports,null).list("flow","0","20",false);
        assertThat(page.items()).isNotEmpty().allSatisfy(item->assertThat(item.latestReport()).satisfies(latest->{
            assertThat(latest.rootCount()).isEqualTo("0");
            assertThat(latest.countedTables()).isEqualTo("0");
            assertThat(latest.mismatchedTables()).isEqualTo("0");
        }));
    }
    @Test void closeClosesIdleTaskAuditsAndReturnsAlreadyClosedIdempotently(){
        var comparison=comparison("a".repeat(64));
        var task=new ValidationReportAdmission.Task("cluster","flow","task",GENERATION);
        var closedFlag=new java.util.concurrent.atomic.AtomicBoolean(false);
        var store=new Store(){
            @Override public Optional<Snapshot> read(String pipeline,String taskId){
                return Optional.of(new Snapshot(task,3,UUID.randomUUID(),comparison,ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT,10),
                        1,UUID.randomUUID(),closedFlag.get(),new Mode(1,null),new Mode(1,null)));
            }
            @Override public ValidationReportAdmission.Closure close(ValidationReportAdmission.Task target){
                assertThat(target).isEqualTo(task);closedFlag.set(true);return ValidationReportAdmission.Closure.CLOSED;
            }
        };
        var audits=new ArrayList<AuditRecord>();
        var service=service(store,new Probe(),audits::add,null,ignored->ValidationOperation.OwnerLease.UNKNOWN,null,null);
        var cmd=UUID.randomUUID().toString();
        assertThat(service.close("alice",new ValidationConfigurationService.Close("flow","task",GENERATION.toString(),"2",cmd)).outcome()).isEqualTo("CONFLICT");
        var first=service.close("alice",new ValidationConfigurationService.Close("flow","task",GENERATION.toString(),"3",cmd));
        assertThat(first.outcome()).isEqualTo("CLOSED");assertThat(first.closed()).isTrue();assertThat(first.revision()).isEqualTo("3");
        var second=service.close("alice",new ValidationConfigurationService.Close("flow","task",GENERATION.toString(),"3",cmd));
        assertThat(second.outcome()).isEqualTo("ALREADY_CLOSED");assertThat(second.closed()).isTrue();
        assertThat(audits).hasSize(3).allSatisfy(record->assertThat(record.operationId()).isEqualTo("validation.close"));
    }
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(ValidationTaskStore.Phase.class)
    void closeStopsActiveRunDisablesScheduleAndClosesOnlyOnceDrained(ValidationTaskStore.Phase phase){
        var comparison=comparison("a".repeat(64));
        var task=new ValidationReportAdmission.Task("cluster","flow","task",GENERATION);
        var owner=new ValidationOwner("cluster","flow","node","boot",1,1,1);
        var spec=new ValidationRunSpec(comparison,ValidationMode.FULL,ValidationMethod.COUNT);
        var run=new ValidationRunIdentity(owner,"task","active-run",ValidationMode.FULL,spec.fingerprint(),1,comparison.comparisonRulesVersion());
        var startCmd=UUID.randomUUID().toString();
        var activePermission=new ValidationTaskStore.Permission(new ValidationReportAdmission.Start(task,4,1,startCmd,run),phase);
        var scheduleOn=new java.util.concurrent.atomic.AtomicBoolean(true);
        var currentRevision=new java.util.concurrent.atomic.AtomicLong(4);
        var lastCmd=new java.util.concurrent.atomic.AtomicReference<>(UUID.randomUUID());
        var closeCalls=new AtomicInteger();
        var store=new Store(){
            @Override public Optional<Snapshot> read(String pipeline,String taskId){
                var fullSettings=new ValidationTaskStore.Full(ValidationMethod.COUNT,1,
                        new ValidationSchedule.Interval(10,ValidationSchedule.Unit.MINUTES,Instant.EPOCH,"UTC"),scheduleOn.get(),10);
                var settings=new ValidationTaskStore.Settings(fullSettings,new ValidationTaskStore.Incremental(0,10));
                return Optional.of(new Snapshot(task,currentRevision.get(),lastCmd.get(),comparison,settings,
                        1,UUID.randomUUID(),false,new Mode(2,activePermission),new Mode(1,null)));
            }
            @Override public Write disableSchedule(DisableSchedule command){
                scheduleOn.set(false);currentRevision.set(command.expectedRevision()+1);lastCmd.set(command.commandId());return Write.APPLIED;
            }
            @Override public ValidationReportAdmission.Closure close(ValidationReportAdmission.Task target){
                closeCalls.incrementAndGet();return ValidationReportAdmission.Closure.CLOSED;
            }
        };
        var drain=new java.util.concurrent.atomic.AtomicReference<>(ValidationOperation.Drain.NOT_DRAINED);
        ValidationStopProbe stops=operation->new ValidationOperation.Response(){
            @Override public ValidationOperation.Status value(){
                return new ValidationOperation.Status(operation,"active-run",ValidationOperation.Outcome.PENDING,"STOPPING",
                        true,false,false,drain.get()==ValidationOperation.Drain.DRAINED,drain.get(),null,List.of());
            }
            @Override public void close(){}
        };
        var ctx=new ValidationOperation.Context("cluster","node","boot",UUID.randomUUID(),UUID.randomUUID());
        var service=service(store,new Probe(),ignored->{},ctx,ignored->ValidationOperation.OwnerLease.LIVE,null,
                phase == ValidationTaskStore.Phase.CLOSED ? null : stops, original -> {
                    assertThat(original).isEqualTo(activePermission.start());
                    return drain.get() == ValidationOperation.Drain.DRAINED;
                });
        var closeCmd=UUID.randomUUID().toString();
        var stopping=service.close("alice",new ValidationConfigurationService.Close("flow","task",GENERATION.toString(),"4",closeCmd));
        assertThat(stopping.outcome()).isEqualTo("STOPPING");
        assertThat(stopping.closed()).isFalse();
        assertThat(stopping.revision()).isEqualTo("5");
        assertThat(scheduleOn).isFalse();
        assertThat(closeCalls).hasValue(0);

        drain.set(ValidationOperation.Drain.DRAINED);
        var closed=service.close("alice",new ValidationConfigurationService.Close("flow","task",GENERATION.toString(),"4",closeCmd));
        assertThat(closed.outcome()).isEqualTo("CLOSED");
        assertThat(closed.closed()).isTrue();
        assertThat(closed.revision()).isEqualTo("5");
        assertThat(closeCalls).hasValue(1);
    }
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void concurrentCloseReturnsOnlyTheStoredRevisionOfTheOriginalGeneration(boolean replaced) {
        var comparison = comparison("a".repeat(64));
        var store = new Store() {
            private boolean closed;
            @Override public Optional<Snapshot> read(String pipeline, String taskId) {
                var generation = closed && replaced ? UUID.randomUUID() : GENERATION;
                var task = new ValidationReportAdmission.Task("cluster", pipeline, taskId, generation);
                var full = new Full(ValidationMethod.COUNT, 1,
                        new ValidationSchedule.Interval(10, ValidationSchedule.Unit.MINUTES, Instant.EPOCH, "UTC"), !closed, 10);
                return Optional.of(new Snapshot(task, closed ? 5 : 4, UUID.randomUUID(), comparison,
                        new Settings(full, new Incremental(0, 10)), 1, UUID.randomUUID(), closed,
                        new Mode(1, null), new Mode(1, null)));
            }
            @Override public Write disableSchedule(DisableSchedule command) {
                closed = true;
                return Write.CLOSED;
            }
        };
        var result = service(store, new Probe(), ignored -> {}, null, ignored -> ValidationOperation.OwnerLease.UNKNOWN, null, null)
                .close("alice", new ValidationConfigurationService.Close("flow", "task", GENERATION.toString(), "4", UUID.randomUUID().toString()));
        assertThat(result.outcome()).isEqualTo(replaced ? "CONFLICT" : "ALREADY_CLOSED");
        assertThat(result.revision()).isEqualTo(replaced ? null : "5");
    }

    @Test void sealConflictAcknowledgesOnlyTheDisableCommittedByThisCommand() {
        var task = new ValidationReportAdmission.Task("cluster", "flow", "task", GENERATION);
        var comparison = comparison("a".repeat(64));
        var store = new Store() {
            private UUID mutation = UUID.randomUUID();
            private long revision = 4;
            @Override public Optional<Snapshot> read(String pipeline, String taskId) {
                var full = new Full(ValidationMethod.COUNT, 1,
                        new ValidationSchedule.Interval(10, ValidationSchedule.Unit.MINUTES, Instant.EPOCH, "UTC"), revision == 4, 10);
                return Optional.of(new Snapshot(task, revision, mutation, comparison,
                        new Settings(full, new Incremental(0, 10)), 1, UUID.randomUUID(), false,
                        new Mode(1, null), new Mode(1, null)));
            }
            @Override public Write disableSchedule(DisableSchedule command) {
                mutation = command.commandId();
                revision++;
                return Write.APPLIED;
            }
            @Override public ValidationReportAdmission.Closure closeIfCurrent(Snapshot observed, long expected) {
                assertThat(expected).isEqualTo(revision);
                return ValidationReportAdmission.Closure.STALE;
            }
        };
        var service = service(store, new Probe(), ignored -> {}, null, ignored -> ValidationOperation.OwnerLease.UNKNOWN, null, null);
        var command = new ValidationConfigurationService.Close("flow", "task", GENERATION.toString(), "4", UUID.randomUUID().toString());
        var result = service.close("alice", command);
        assertThat(result.outcome()).isEqualTo("CONFLICT");
        assertThat(result.revision()).isEqualTo("5");
        assertThat(result.taskGeneration()).isEqualTo(GENERATION.toString());
        assertThat(service.close("alice", command)).isEqualTo(result);
        var stale = service.close("alice", new ValidationConfigurationService.Close("flow", "task", GENERATION.toString(), "4", UUID.randomUUID().toString()));
        assertThat(stale.outcome()).isEqualTo("CONFLICT");
        assertThat(stale.revision()).isNull();
    }

    @Test void closeHandlesMissingTaskInvalidInputStoreRacesAndUnavailableStopProbe(){
        var comparison=comparison("a".repeat(64));
        var task=new ValidationReportAdmission.Task("cluster","flow","task",GENERATION);
        var owner=new ValidationOwner("cluster","flow","node","boot",1,1,1);
        var spec=new ValidationRunSpec(comparison,ValidationMode.FULL,ValidationMethod.COUNT);
        var run=new ValidationRunIdentity(owner,"task","active-run",ValidationMode.FULL,spec.fingerprint(),1,comparison.comparisonRulesVersion());
        var activePermission=new ValidationTaskStore.Permission(new ValidationReportAdmission.Start(task,4,1,UUID.randomUUID().toString(),run),ValidationTaskStore.Phase.OPEN);
        var cmd=UUID.randomUUID().toString();

        var missing=service(new Store(),new Probe(),ignored->{},null,ignored->ValidationOperation.OwnerLease.UNKNOWN,null,null);
        assertThatThrownBy(()->missing.close("alice",null)).isInstanceOf(TapstateException.class);
        assertThat(missing.close("alice",new ValidationConfigurationService.Close("flow","task",GENERATION.toString(),"1",cmd)).outcome())
                .isEqualTo("CONFLICT");

        var scheduleConflictStore=new Store(){
            @Override public Optional<Snapshot> read(String pipeline,String taskId){
                var full=new ValidationTaskStore.Full(ValidationMethod.COUNT,1,
                        new ValidationSchedule.Interval(10,ValidationSchedule.Unit.MINUTES,Instant.EPOCH,"UTC"),true,10);
                return Optional.of(new Snapshot(task,4,UUID.randomUUID(),comparison,
                        new ValidationTaskStore.Settings(full,new ValidationTaskStore.Incremental(0,10)),1,UUID.randomUUID(),false,
                        new Mode(1,null),new Mode(1,null)));
            }
            @Override public Write disableSchedule(DisableSchedule command){return Write.CONFLICT;}
        };
        assertThat(service(scheduleConflictStore,new Probe(),ignored->{},null,ignored->ValidationOperation.OwnerLease.UNKNOWN,null,null)
                .close("alice",new ValidationConfigurationService.Close("flow","task",GENERATION.toString(),"4",cmd)).outcome()).isEqualTo("CONFLICT");

        var activeStore=new Store(){
            @Override public Optional<Snapshot> read(String pipeline,String taskId){
                return Optional.of(new Snapshot(task,4,UUID.randomUUID(),comparison,ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT,10),
                        1,UUID.randomUUID(),false,new Mode(2,activePermission),new Mode(1,null)));
            }
        };
        assertThat(service(activeStore,new Probe(),ignored->{},null,ignored->ValidationOperation.OwnerLease.UNKNOWN,null,null)
                .close("alice",new ValidationConfigurationService.Close("flow","task",GENERATION.toString(),"4",cmd)).outcome()).isEqualTo("STOPPING");

        var staleCloseStore=new Store(){
            @Override public Optional<Snapshot> read(String pipeline,String taskId){
                return Optional.of(new Snapshot(task,4,UUID.randomUUID(),comparison,ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT,10),
                        1,UUID.randomUUID(),false,new Mode(1,null),new Mode(1,null)));
            }
            @Override public ValidationReportAdmission.Closure close(ValidationReportAdmission.Task target){return ValidationReportAdmission.Closure.STALE;}
        };
        assertThat(service(staleCloseStore,new Probe(),ignored->{},null,ignored->ValidationOperation.OwnerLease.UNKNOWN,null,null)
                .close("alice",new ValidationConfigurationService.Close("flow","task",GENERATION.toString(),"4",cmd)).outcome()).isEqualTo("CONFLICT");

        var alreadyClosedStore=new Store(){
            @Override public Optional<Snapshot> read(String pipeline,String taskId){
                return Optional.of(new Snapshot(task,4,UUID.randomUUID(),comparison,ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT,10),
                        1,UUID.randomUUID(),false,new Mode(1,null),new Mode(1,null)));
            }
            @Override public ValidationReportAdmission.Closure close(ValidationReportAdmission.Task target){return ValidationReportAdmission.Closure.ALREADY_CLOSED;}
        };
        assertThat(service(alreadyClosedStore,new Probe(),ignored->{},null,ignored->ValidationOperation.OwnerLease.UNKNOWN,null,null)
                .close("alice",new ValidationConfigurationService.Close("flow","task",GENERATION.toString(),"4",cmd)).outcome()).isEqualTo("ALREADY_CLOSED");

        var emptyListStore=new Store(){
            @Override public Page list(String pipeline,int offset,int limit,boolean includeClosed){return new Page(List.of(),0,offset,limit);}
        };
        var emptyPage=service(emptyListStore,new Probe(),ignored->{},null,ignored->ValidationOperation.OwnerLease.UNKNOWN,null,null).list("flow","0","20",false);
        assertThat(emptyPage.items()).isEmpty();
        assertThat(emptyPage.total()).isEqualTo("0");
    }
}
