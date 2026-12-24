package io.tapstate.app;

import com.hazelcast.config.Config;
import com.hazelcast.config.ExecutorConfig;
import com.hazelcast.core.*;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.engine.validation.ValidationProcessorRegistry;
import io.tapstate.runtime.probe.ValidationOperation;
import io.tapstate.spi.store.*;
import io.tapstate.testsupport.RequiresDocker;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import static org.assertj.core.api.Assertions.*;

/** Real timer dispatch, native CONFIG/CACHE, member RPC, Jet and Mongo PDK; controlled UTC, not Cloud/PO acceptance. */
@RequiresDocker
class NativeValidationSchedulerIT {
    @Container static final MongoDBContainer MONGO=NativeValidationOwnerReservationsIT.MONGO;
    private static final class Time extends Clock {
        final AtomicReference<Instant> now=new AtomicReference<>(Instant.parse("2026-10-29T00:00:01Z"));
        @Override public ZoneId getZone(){return ZoneOffset.UTC;}@Override public Clock withZone(ZoneId zone){return this;}@Override public Instant instant(){return now.get();}
    }
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"0,6,true", "5,30,true", "0,31,false", "6,6,false"})
    @Timeout(90)
    void scheduledTriggerAndOwnerPreparationHaveSeparateWindows(int trigger, int prepared, boolean admitted)
            throws Exception {
        var time = new Time();
        var due = time.instant().plusSeconds(60);
        var redactor = new io.tapstate.core.logging.SecretRedactor();
        var facts = new MemoryValidationSchedules();
        try (var f = new NativeValidationOwnerReservationsIT.Fixture();
                var alerts = new NativeValidationAlertFacts(f.configuration, () -> {}, redactor);
                var runs = new NativeValidationRuns(f.owners, f.resources, f.process, f.timers, time, redactor);
                var processors = new ValidationProcessorRegistry(f.member, () -> {});
                var router = new ValidationOwnerRouter(f.member, f.gate, () -> WorkloadClaimFence.from(f.node),
                        f.owners::readOwner, f.owners, new NativeValidationCommands(f.owners, runs, f.member, processors,
                                f.process, original -> { throw new AssertionError("late work must not start"); }),
                        () -> {}, Duration.ofSeconds(5));
                var coordinator = new NativeValidationStartCoordinator(f.member, f.configuration, router, f.resources,
                        f.process, () -> {}, Duration.ofSeconds(12), time);
                var scheduler = new NativeValidationScheduler(f.configuration, f.resources, f.process, () -> coordinator,
                        facts, time, new ValidationScheduleCalculator(), () -> {}, System::nanoTime, alerts)) {
            var schedule = new ValidationSchedule.Interval(1, ValidationSchedule.Unit.MINUTES, time.instant(), "UTC");
            var full = new ValidationTaskStore.Full(ValidationMethod.COUNT, 1, schedule, true, 10);
            var saved = f.tasks.read("flow", "task").orElseThrow();
            assertThat(f.tasks.update(new ValidationTaskStore.Update(f.task, 1, f.comparison,
                    new ValidationTaskStore.Settings(full, saved.settings().incremental()), UUID.randomUUID())))
                    .isEqualTo(ValidationTaskStore.Write.APPLIED);
            var attempted = new AtomicBoolean();
            f.startup = (inputs, spec) -> {
                attempted.set(true);
                time.now.set(due.plusSeconds(prepared));
                return new NativeValidationOwnerReservations.StartupGate(true,
                        () -> ValidationRunLifecycle.Readiness.WAITING_FOR_INITIAL_LOAD);
            };
            scheduler.start();
            await(() -> fact(facts, coordinator, f.task, 2).filter(value -> due.equals(value.nextDue())).isPresent());
            time.now.set(due.plusSeconds(trigger));
            await(() -> fact(facts, coordinator, f.task, 2).filter(value -> due.equals(value.lastDue())).isPresent()
                    && (admitted || f.resources.snapshot().metadataFrames() == 0));
            assertThat(attempted.get()).isEqualTo(trigger <= 5);
            assertThat(time.instant()).isEqualTo(due.plusSeconds(prepared));
            if (admitted) {
                assertThat(fact(facts, coordinator, f.task, 2).orElseThrow().state())
                        .isEqualTo(ValidationScheduleObservations.State.START_REQUESTED);
                await(() -> f.tasks.read("flow", "task").orElseThrow().full().permission() != null);
                var mode = f.tasks.read("flow", "task").orElseThrow().full();
                assertThat(mode.scheduledAdmission().lastDue()).isEqualTo(due);
                assertThat(mode.nextStartSequence()).isEqualTo(2);
                return;
            }
            await(() -> alerts.snapshot().complete());
            assertThat(alerts.snapshot().failures()).isEmpty();
            assertThat(fact(facts, coordinator, f.task, 2).orElseThrow().state())
                    .isEqualTo(ValidationScheduleObservations.State.SKIPPED_LATE);
            assertThat(f.tasks.read("flow", "task").orElseThrow().full().permission()).isNull();
            assertThat(f.member.getJet().getJobs()).isEmpty();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {6, 31})
    @Timeout(90)
    void slowCountDoesNotConsumeAnotherTasksTriggerWindow(int elapsed) throws Exception {
        var time = new Time();
        var due = time.instant().plusSeconds(60);
        var facts = new MemoryValidationSchedules();
        var preparing = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var f = new NativeValidationOwnerReservationsIT.Fixture();
                var runs = new NativeValidationRuns(f.owners, f.resources, f.process, f.timers, time,
                        new io.tapstate.core.logging.SecretRedactor());
                var processors = new ValidationProcessorRegistry(f.member, () -> {});
                var router = new ValidationOwnerRouter(f.member, f.gate, () -> WorkloadClaimFence.from(f.node),
                        f.owners::readOwner, f.owners, new NativeValidationCommands(f.owners, runs, f.member, processors,
                                f.process, original -> { throw new AssertionError("waiting runs must not read"); }),
                        () -> {}, Duration.ofSeconds(5));
                var coordinator = new NativeValidationStartCoordinator(f.member, f.configuration, router, f.resources,
                        f.process, () -> {}, Duration.ofSeconds(12), time);
                var scheduler = new NativeValidationScheduler(f.configuration, f.resources, f.process, () -> coordinator,
                        facts, time, new ValidationScheduleCalculator(), () -> {})) {
            var schedule = new ValidationSchedule.Interval(1, ValidationSchedule.Unit.MINUTES, time.instant(), "UTC");
            var settings = new ValidationTaskStore.Settings(new ValidationTaskStore.Full(ValidationMethod.COUNT, 1,
                    schedule, true, 10), new ValidationTaskStore.Incremental(0, 10));
            var flow = (PipelineResource) f.configuration.artifacts().get("flow").orElseThrow();
            var peer = new PipelineResource("other", null, flow.sources(), null, null, flow.serve(), null, null);
            assertThat(f.configuration.artifacts().create(peer)).isEqualTo(ArtifactMutation.CREATED);
            var hashes = new TreeMap<>(f.comparison.dependencyHashes());
            hashes.remove(flow.id());
            hashes.put(peer.id(), CanonicalHash.of(peer));
            var other = new ValidationTaskSpec(peer.id(), hashes, 1, "rules", f.comparison.mappings());
            var tasks = new ArrayList<ValidationReportAdmission.Task>();
            for (var spec : List.of(f.comparison, other)) {
                var task = new ValidationReportAdmission.Task("cluster", spec.pipelineId(), "scheduled", UUID.randomUUID());
                assertThat(f.tasks.create(new ValidationTaskStore.Create(task, spec, settings, UUID.randomUUID())))
                        .isEqualTo(ValidationTaskStore.Write.APPLIED);
                tasks.add(task);
            }
            var attempts = new AtomicInteger();
            f.startup = (saved, spec) -> {
                attempts.incrementAndGet();
                try (var probe = f.resources.admitProbe()) {
                    probe.require();
                    preparing.countDown();
                    if (!release.await(15, TimeUnit.SECONDS)) throw new AssertionError("probe was not released");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
                return new NativeValidationOwnerReservations.StartupGate(true,
                        () -> ValidationRunLifecycle.Readiness.WAITING_FOR_INITIAL_LOAD);
            };
            scheduler.start();
            await(() -> tasks.stream().allMatch(task -> fact(facts, coordinator, task, 1)
                    .filter(value -> due.equals(value.nextDue())).isPresent()));
            time.now.set(due);
            try {
                assertThat(preparing.await(10, TimeUnit.SECONDS)).isTrue();
                // A barrier behind both triggers must pass while the first native probe is still held.
                Future<Boolean> barrier;
                synchronized (scheduler) {
                    var dispatch = (ThreadPoolExecutor) org.springframework.test.util.ReflectionTestUtils
                            .getField(scheduler, "starts");
                    barrier = dispatch.submit(() -> true);
                }
                assertThat(barrier.get(5, TimeUnit.SECONDS)).isTrue();
            } finally {
                time.now.set(due.plusSeconds(elapsed));
                release.countDown();
            }
            for (var task : tasks) {
                await(() -> fact(facts, coordinator, task, 1).filter(value -> due.equals(value.lastDue())).isPresent());
                var observed = fact(facts, coordinator, task, 1).orElseThrow();
                if (elapsed > 30) {
                    assertThat(observed.state()).as("expired %s", observed)
                            .isEqualTo(ValidationScheduleObservations.State.SKIPPED_LATE);
                    assertThat(f.tasks.read(task.pipelineId(), task.taskId()).orElseThrow().full().permission()).isNull();
                    continue;
                }
                assertThat(observed.state()).as("scheduled result %s", observed)
                        .isEqualTo(ValidationScheduleObservations.State.START_REQUESTED);
                await(() -> f.tasks.read(task.pipelineId(), task.taskId()).orElseThrow().full().permission() != null);
                var mode = f.tasks.read(task.pipelineId(), task.taskId()).orElseThrow().full();
                assertThat(mode.scheduledAdmission().lastDue()).isEqualTo(due);
                assertThat(mode.nextStartSequence()).isEqualTo(2);
            }
            assertThat(attempts.get()).isEqualTo(elapsed > 30 ? 1 : 2);
        }
    }

    @Test void discoveryRefusalRecordsTheOriginalTaskAndCauseWithoutAnAttempt()throws Exception{
        var reads=new AtomicInteger();
        try(var f=new NativeValidationOwnerReservationsIT.Fixture();
                var alerts=new NativeValidationAlertFacts(f.configuration,()->{
                    if(reads.incrementAndGet()==1)throw new io.tapstate.core.common.TapstateException(
                            ValidationError.READ_FAILED,Map.of("table","first alert authority read"),null);
                },new io.tapstate.core.logging.SecretRedactor())){
            var time=new Time();var saved=f.tasks.read("flow","task").orElseThrow();
            var full=new ValidationTaskStore.Full(ValidationMethod.COUNT,1,new ValidationSchedule.Cron("* * * * *","UTC"),true,10);
            assertThat(f.tasks.update(new ValidationTaskStore.Update(f.task,1,f.comparison,
                    new ValidationTaskStore.Settings(full,saved.settings().incremental()),UUID.randomUUID()))).isEqualTo(ValidationTaskStore.Write.APPLIED);
            var cause=new io.tapstate.core.common.TapstateException(ValidationError.SCHEDULE_SEARCH_EXHAUSTED,Map.of("limit",1),
                    new IllegalArgumentException("original schedule cause"));
            var calculator=new ValidationSchedule.Calculator(){
                @Override public ValidationSchedule.Preview preview(ValidationSchedule schedule,Instant base,long revision,ValidationSchedule.SearchBudget budget){
                    throw new AssertionError("discovery does not preview");
                }
                @Override public Instant nextAfter(ValidationSchedule schedule,Instant after,ValidationSchedule.SearchBudget budget){throw cause;}
            };
            try(var router=new ValidationOwnerRouter(f.member,f.gate,()->WorkloadClaimFence.from(f.node),f.owners::readOwner,f.owners,()->{},Duration.ofSeconds(5));
                    var coordinator=new NativeValidationStartCoordinator(f.member,f.configuration,router,f.resources,f.process,()->{},Duration.ofSeconds(12),time);
                    var scheduler=new NativeValidationScheduler(f.configuration,f.resources,f.process,()->coordinator,new MemoryValidationSchedules(),
                            time,calculator,()->{},System::nanoTime,alerts)){
                scheduler.start();
                await(()->alerts.snapshot().failures().size()==1);
                assertThat(alerts.snapshot().failures()).singleElement().satisfies(failure->{
                    assertThat(failure.occurrence().task()).isEqualTo(f.task);
                    assertThat(failure.occurrence().command()).isNull();
                    assertThat(failure.runId()).isNull();
                    assertThat(failure.revision()).isEqualTo(2);
                    assertThat(failure.errorCode()).isEqualTo(cause.code().code());
                    assertThat(failure.localDiagnosis().technical()).contains("original schedule cause");
                    assertThat(failure.firstLaterFullSequence()).isEqualTo(1);
                });
                assertThat(reads.get()).isGreaterThan(1);
                assertThat(f.tasks.read("flow","task").orElseThrow().full().permission()).isNull();
            }
        }
    }
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    @Timeout(90)
    void manualAndScheduledWorkersRetireOneOriginalFailure(boolean scheduled) throws Exception {
        var allowFailure = new CountDownLatch(1);
        var activeRun = new AtomicReference<ValidationRunIdentity>();
        var clock = new Time();
        Runnable active = () -> {};
        var redactor = new io.tapstate.core.logging.SecretRedactor();
        try (var f = NativeValidationOwnerReservationsIT.Fixture.withSuccessHandoff();
                var alerts = new NativeValidationAlertFacts(f.configuration, active, redactor)) {
            var saved = f.tasks.read("flow", "task").orElseThrow();
            var due = clock.instant().plusSeconds(60);
            var full = new ValidationTaskStore.Full(ValidationMethod.COUNT, 1,
                    new ValidationSchedule.Interval(1, ValidationSchedule.Unit.MINUTES, clock.instant(), "UTC"), true, 10);
            assertThat(f.tasks.update(new ValidationTaskStore.Update(f.task, saved.revision(), f.comparison,
                    new ValidationTaskStore.Settings(full, saved.settings().incremental()), UUID.randomUUID())))
                    .isEqualTo(ValidationTaskStore.Write.APPLIED);
            var configured = f.tasks.read("flow", "task").orElseThrow();
            f.owners.close();
            String expectedCode = (scheduled ? ValidationError.READ_FAILED : ValidationError.UNEXPECTED_FAILURE).code();
            NativeValidationFullJob.Factory failure = original -> {
                activeRun.set(original.resources().budget().identity());
                try {
                    if (!allowFailure.await(20, TimeUnit.SECONDS)) throw new AssertionError("the live worker was not observed");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
                if (scheduled) throw new io.tapstate.core.common.TapstateException(ValidationError.READ_FAILED,
                        Map.of("table", "orders"), new IllegalStateException("original worker failure"));
                throw new IllegalStateException("original worker failure");
            };
            var schedules = new MemoryValidationSchedules();
            try (var owners = f.owner(f.resources, alerts);
                    var runs = new NativeValidationRuns(owners, f.resources, f.process, f.timers, clock, redactor);
                    var processors = new ValidationProcessorRegistry(f.member, active);
                    var router = new ValidationOwnerRouter(f.member, f.gate, () -> WorkloadClaimFence.from(f.node),
                            owners::readOwner, owners, new NativeValidationCommands(owners, runs, f.member, processors, f.process, failure),
                            active, Duration.ofSeconds(5));
                    var coordinator = new NativeValidationStartCoordinator(f.member, f.configuration, router, f.resources,
                            f.process, active, Duration.ofSeconds(12), clock);
                    var scheduler = new NativeValidationScheduler(f.configuration, f.resources, f.process, () -> coordinator,
                            schedules, clock, new ValidationScheduleCalculator(), active, System::nanoTime, alerts)) {
                UUID manualCommand = UUID.randomUUID();
                try {
                    if (scheduled) {
                        scheduler.start();
                        await(() -> fact(schedules, coordinator, f.task, configured.revision())
                                .filter(value -> due.equals(value.nextDue())).isPresent());
                        clock.now.set(due);
                    } else {
                        var operation = new ValidationOperation(coordinator.context(), "flow", "task", f.task.generation(),
                                configured.revision(), 1, manualCommand);
                        try (var receipt = coordinator.start(operation)) {
                            assertThat(receipt.value().outcome()).isIn(ValidationOperation.Outcome.PENDING, ValidationOperation.Outcome.ACCEPTED);
                        }
                    }
                    await(() -> activeRun.get() != null && runs.read(activeRun.get()).state() == ValidationRunState.RUNNING);
                } finally {
                    allowFailure.countDown();
                }
                await(() -> alerts.snapshot().complete() && alerts.snapshot().failures().size() == 1);
                var fact = alerts.snapshot().failures().getFirst();
                assertThat(fact.occurrence().task()).isEqualTo(f.task);
                assertThat(fact.runId()).isEqualTo(activeRun.get().runId());
                assertThat(fact.errorCode()).isEqualTo(expectedCode);
                var reference = new ValidationReports.Reference("flow", "task", ValidationMode.FULL, fact.runId(),
                        f.task.generation(), 1);
                await(() -> f.configuration.validationReports(active).find(reference)
                        .map(report -> report.closed() && report.terminal() == ValidationRunState.FAILED).orElse(false));
                var originalCommand = scheduled ? ValidationScheduleIdentity.command(
                        "cluster", "flow", "task", f.task.generation(), configured.revision(), due) : manualCommand;
                assertThat(fact.occurrence().command()).isEqualTo(originalCommand.toString());
                assertThat(alerts.successes(null, 8)).isEmpty();
            }
        }
    }

    @Test @Timeout(90) void aFutureIntervalSealsAnExpiredBornPermissionBeforeStartingANewPdkRun()throws Exception{
        try(var f=new NativeValidationOwnerReservationsIT.Fixture(Duration.ofSeconds(2))){
            var source="expired_source_"+f.suffix;var target="expired_target_"+f.suffix;var time=new Time();
            try{
                NativeValidationMetadataIT.seed(f,source,target);var artifact=NativeValidationPdkCountIT.artifact("mongodb");
                var task=create(f,time,new ValidationSchedule.Interval(1,ValidationSchedule.Unit.MINUTES,time.instant(),"UTC"),artifact);
                var oldRequest=new ValidationOwnerRouter.Request("flow",task.taskId(),task.generation(),1,1,"FULL",UUID.randomUUID(),"old-born-run");
                var oldOwner=f.owners.reserve(oldRequest);assertThat(oldOwner.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
                var saved=f.tasks.read("flow",task.taskId()).orElseThrow();var spec=new ValidationRunSpec(saved.comparison(),ValidationMode.FULL,ValidationMethod.COUNT);
                var identity=new ValidationRunIdentity(oldOwner.owner(),task.taskId(),oldRequest.run(),ValidationMode.FULL,spec.fingerprint(),spec.task().mappingRevision(),spec.task().comparisonRulesVersion());
                var original=new ValidationReportAdmission.Start(task,1,1,oldRequest.command().toString(),identity);
                var access=f.configuration.prepareValidationAccess("flow",f.scope,f.cache,WorkloadClaimFence.from(f.node),()->{});
                assertThat(access.admissions().reserve(original)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
                assertThat(access.control().join(new ValidationControlStore.Run(identity,1,original,spec))).isEqualTo(ValidationControlStore.Join.JOINED);
                access.admissions().open(new ValidationReportAdmission.Open(original,spec));
                f.owners.close();f.resources.close();
                var resources=f.process.bind("cluster","node","boot",4,()->{});
                try(var replacement=f.owner(resources)){
                    await(()->replacement.readPreparedOwner("flow").filter(value->!value.leased()).isPresent());
                    var prepared=new AtomicInteger();var plans=new NativeValidationPdkPlans(id->artifact,time);
                    try(var runs=new NativeValidationRuns(replacement,resources,f.process,f.timers,time,new io.tapstate.core.logging.SecretRedactor());
                            var processors=new ValidationProcessorRegistry(f.member,()->{});
                            var router=new ValidationOwnerRouter(f.member,f.gate,()->WorkloadClaimFence.from(f.node),replacement::readOwner,replacement,
                                    new NativeValidationCommands(replacement,runs,f.member,processors,f.process,reservation->{
                                        assertThat(reservation.request.run()).isNotEqualTo(oldRequest.run());prepared.incrementAndGet();return plans.prepare(reservation);
                                    }),()->{},Duration.ofSeconds(5),System::nanoTime,replacement::readPreparedOwner);
                            var coordinator=new NativeValidationStartCoordinator(f.member,f.configuration,router,resources,f.process,()->{},Duration.ofSeconds(12),time)){
                        var facts=new MemoryValidationSchedules();
                        try(var scheduler=new NativeValidationScheduler(f.configuration,resources,f.process,()->coordinator,facts,time,new ValidationScheduleCalculator(),()->{})){
                            scheduler.start();await(()->fact(facts,coordinator,task,1).isPresent());
                            assertThat(f.tasks.read("flow",task.taskId()).orElseThrow().full().permission().phase()).isEqualTo(ValidationTaskStore.Phase.BORN);
                            time.now.set(Instant.parse("2026-10-29T00:01:01Z"));
                            await(()->f.configuration.validationReports(()->{}).history("flow",task.taskId(),ValidationMode.FULL,new ValidationReports.Paging(0,10))
                                    .items().stream().anyMatch(row->row.terminal()==ValidationRunState.COMPLETED));
                            assertThat(f.tasks.read("flow",task.taskId()).orElseThrow().full().nextStartSequence()).isEqualTo(3);
                            assertThat(prepared).hasValue(1);assertThat(f.member.getJet().getJobs()).hasSize(1);
                            assertThat(f.raw.getDatabase(f.configName).getCollection("validation_reports").find(new org.bson.Document("_id.runId",oldRequest.run())).first()).containsEntry("closed",true);
                            assertThat(f.configuration.validationReports(()->{}).history("flow",task.taskId(),ValidationMode.FULL,new ValidationReports.Paging(0,10)).total()).isEqualTo(2);
                        }
                    }
                }finally{resources.close();}
            }finally{f.raw.getDatabase(source).drop();f.raw.getDatabase(target).drop();}
        }
    }
    @Test @Timeout(90) void twoActualMembersDetectOneIntervalAndCreateOnePdkRun()throws Exception{verifyTwoMembers(false);}
    @Test @Timeout(120) void delayedOccurrenceCannotRebaseAfterAnInterveningManualRun()throws Exception{verifyTwoMembers(true);}
    @Test @Timeout(120) void independentlySkewedMembersCannotReadmitAnOldCycleAfterManualCompletion()throws Exception{verifyTwoMembers(true,true);}
    private void verifyTwoMembers(boolean delayedPeer)throws Exception{verifyTwoMembers(delayedPeer,false);}
    @Test @Timeout(120)
    void scheduledActivationDeliveredAfterTheWindowCannotObtainItsFirstPermission() throws Exception {
        verifyTwoMembers(true, false, Duration.ofSeconds(31));
    }
    private void verifyTwoMembers(boolean delayedPeer,boolean skewed)throws Exception{
        verifyTwoMembers(delayedPeer, skewed, Duration.ZERO);
    }
    private void verifyTwoMembers(boolean delayedPeer, boolean skewed, Duration activationDelay) throws Exception {
        try(var f=new NativeValidationOwnerReservationsIT.Fixture(true)){
            var source="schedule_source_"+f.suffix;var target="schedule_target_"+f.suffix;var time=new Time();var peerTime=skewed?new Time():time;HazelcastInstance peer=null;NodeSessionLease peerLease=null;
            try{
                NativeValidationMetadataIT.seed(f,source,target);var artifact=NativeValidationPdkCountIT.artifact("mongodb");
                var task=create(f,time,new ValidationSchedule.Interval(1,ValidationSchedule.Unit.MINUTES,time.instant(),"UTC"),artifact);
                peer=peer(f.member);var exactPeer=peer;var committed=new ClusterMembership("cluster",2,Set.of("node","peer"));f.gate.install(committed);f.gate.apply(f.member.getCluster().getMembers());
                long asked=System.nanoTime();var node=f.cache.workloadClaims(f.scope).acquire(new WorkloadClaimKey("cluster",WorkloadClaimType.NODE_SESSION,"peer"),new WorkloadOwner("peer","boot-peer"),2,Duration.ofMinutes(5)).claim();
                peerLease=new NodeSessionLease(f.cache.workloadClaims(f.scope),node,asked,Duration.ofMinutes(5),Duration.ofMinutes(1),exactPeer::shutdown);var lease=peerLease;
                var properties=new ClusterProperties();properties.setProfile(ClusterProperties.Profile.PROCESS_FAILURE_ONLY);var gate=new ClusterMembershipGate(properties);gate.observeNodeSession(lease::active);gate.install(committed);gate.apply(peer.getCluster().getMembers());
                var peerResources=f.process.bind("cluster","peer","boot-peer",4,()->{if(!lease.active())throw new io.tapstate.core.common.TapstateException(ValidationError.OWNER_NOT_AUTHORIZED,Map.of("pipeline","flow"),null);});
                var redactor = new io.tapstate.core.logging.SecretRedactor();
                if (!activationDelay.isZero()) f.owners.close();
                try (var alerts = activationDelay.isZero() ? null : new NativeValidationAlertFacts(f.configuration, () -> {}, redactor);
                        var owners = alerts == null ? f.owners : f.owner(f.resources, alerts);
                        var runs=new NativeValidationRuns(owners,f.resources,f.process,f.timers,time,redactor);var processors=new ValidationProcessorRegistry(f.member,()->{});
                        var left=new ValidationOwnerRouter(f.member,f.gate,()->WorkloadClaimFence.from(f.node),owners::readOwner,owners,
                                atDelivery(new NativeValidationCommands(owners,runs,f.member,processors,f.process,new NativeValidationPdkPlans(id->artifact,time)), time, activationDelay),()->{},Duration.ofSeconds(5));
                        var right=new ValidationOwnerRouter(peer,gate,()->WorkloadClaimFence.from(node),owners::readOwner,request->ValidationOwnerRouter.Result.capacity(),()->{},Duration.ofSeconds(5));
                        var a=new NativeValidationStartCoordinator(f.member,f.configuration,left,f.resources,f.process,()->{},Duration.ofSeconds(12),time);
                        var b=new NativeValidationStartCoordinator(peer,f.configuration,right,peerResources,f.process,()->{},Duration.ofSeconds(12),peerTime)){
                    var facts=new MemoryValidationSchedules();
                    var peerEntered=new CountDownLatch(1);var releasePeer=new CountDownLatch(1);
                    Runnable peerActive=()->{
                        if(delayedPeer&&Thread.currentThread().getName().equals("validation-schedule-start")){
                            peerEntered.countDown();
                            try{if(!releasePeer.await(30,TimeUnit.SECONDS))throw new AssertionError("delayed scheduler fixture timeout");}
                            catch(InterruptedException interrupted){Thread.currentThread().interrupt();throw new AssertionError(interrupted);}
                        }
                    };
                    try(var first=new NativeValidationScheduler(f.configuration,f.resources,f.process,()->a,facts,time,new ValidationScheduleCalculator(),()->{});
                            var second=new NativeValidationScheduler(f.configuration,peerResources,f.process,()->b,facts,peerTime,new ValidationScheduleCalculator(),peerActive)){
                        first.start();second.start();
                        await(()->fact(facts,a,task,1).isPresent()&&fact(facts,b,task,1).isPresent());
                        time.now.set(Instant.parse("2026-10-29T00:01:01Z"));
                        if(skewed)peerTime.now.set(Instant.parse("2026-10-29T00:01:04Z"));
                        if (!activationDelay.isZero()) {
                            await(() -> fact(facts, a, task, 1).filter(value ->
                                    value.state() == ValidationScheduleObservations.State.START_REQUESTED).isPresent()
                                    && f.resources.snapshot().metadataFrames() == 0);
                            assertThat(time.instant()).isEqualTo(Instant.parse("2026-10-29T00:01:01Z").plus(activationDelay));
                            var mode = f.tasks.read("flow", task.taskId()).orElseThrow().full();
                            assertThat(mode.nextStartSequence()).isOne();
                            assertThat(mode.permission()).isNull();
                            assertThat(mode.scheduledAdmission().lastDue()).isNull();
                            await(() -> alerts.snapshot().complete());
                            assertThat(alerts.snapshot().failures()).isEmpty();
                            assertThat(f.member.getJet().getJobs()).isEmpty();
                            assertThat(f.configuration.validationReports(() -> {}).history("flow", task.taskId(),
                                    ValidationMode.FULL, new ValidationReports.Paging(0, 10)).total()).isZero();
                            return;
                        }
                        try{await(()->f.configuration.validationReports(()->{}).history("flow",task.taskId(),ValidationMode.FULL,new ValidationReports.Paging(0,10)).items().stream().anyMatch(row->row.terminal()==ValidationRunState.COMPLETED));}
                        catch(org.awaitility.core.ConditionTimeoutException failed){throw new AssertionError("scheduled original: a="+fact(facts,a,task,1)+"; b="+fact(facts,b,task,1)+"; originalA="+observed(facts,a,task,1)+"; originalB="+observed(facts,b,task,1)+"; mode="+f.tasks.read("flow",task.taskId()).orElseThrow().full()+"; resources="+f.resources.snapshot()+"; reports="+f.configuration.validationReports(()->{}).history("flow",task.taskId(),ValidationMode.FULL,new ValidationReports.Paging(0,10)),failed);}
                        assertThat(f.tasks.read("flow",task.taskId()).orElseThrow().full().nextStartSequence()).isEqualTo(2);
                        assertThat(f.configuration.validationReports(()->{}).history("flow",task.taskId(),ValidationMode.FULL,new ValidationReports.Paging(0,10)).total()).isEqualTo(1);
                        assertThat(f.member.getJet().getJobs()).hasSize(1);
                        if(delayedPeer){
                            assertThat(peerEntered.await(5,TimeUnit.SECONDS)).isTrue();
                            await(()->f.tasks.read("flow",task.taskId()).orElseThrow().full().permission().phase()==ValidationTaskStore.Phase.CLOSED&&f.resources.snapshot().metadataFrames()==0);
                            var manual=new ValidationOperation(a.context(),"flow",task.taskId(),task.generation(),1,2,UUID.randomUUID());
                            try(var accepted=a.start(manual)){assertThat(accepted.value().outcome()).isIn(ValidationOperation.Outcome.PENDING,ValidationOperation.Outcome.ACCEPTED);}
                            await(()->f.tasks.read("flow",task.taskId()).orElseThrow().full().nextStartSequence()==3
                                    &&f.tasks.read("flow",task.taskId()).orElseThrow().full().permission().phase()==ValidationTaskStore.Phase.CLOSED
                                    &&f.configuration.validationReports(()->{}).history("flow",task.taskId(),ValidationMode.FULL,new ValidationReports.Paging(0,10)).total()==2
                                    &&f.resources.snapshot().metadataFrames()==0);
                            assertThat(f.member.getJet().getJobs()).hasSize(2);
                            releasePeer.countDown();
                            await(()->{synchronized(second){
                                var values=(Map<?,?>)org.springframework.test.util.ReflectionTestUtils.getField(second,"entries");
                                return values.values().stream().noneMatch(value->Boolean.TRUE.equals(org.springframework.test.util.ReflectionTestUtils.getField(value,"pending")));
                            }});
                            assertThat(f.tasks.read("flow",task.taskId()).orElseThrow().full().nextStartSequence()).isEqualTo(3);
                            assertThat(f.configuration.validationReports(()->{}).history("flow",task.taskId(),ValidationMode.FULL,new ValidationReports.Paging(0,10)).total()).isEqualTo(2);
                            assertThat(f.member.getJet().getJobs()).hasSize(2);
                        }
                    }finally{releasePeer.countDown();}
                }finally{peerResources.close();}
            }finally{
                if(peerLease!=null){var stopped=peer;peerLease.stopAndClose(()->{if(stopped!=null)stopped.shutdown();});}else if(peer!=null)peer.shutdown();
                // A peer's shutdown return does not publish its departure on this member. Let the
                // surviving view settle before its own graceful Jet shutdown broadcasts to members.
                var local = f.member.getCluster().getLocalMember().getUuid();
                await(() -> f.member.getCluster().getMembers().size() == 1
                        && f.member.getCluster().getMembers().iterator().next().getUuid().equals(local));
                f.raw.getDatabase(source).drop();f.raw.getDatabase(target).drop();
            }
        }
    }
    @Test @Timeout(90) void cronSkipsBusyLateAndDowntimeOccurrencesAndOffFencesTheNextTick()throws Exception{
        try(var f=new NativeValidationOwnerReservationsIT.Fixture()){
            var source="cron_source_"+f.suffix;var target="cron_target_"+f.suffix;var time=new Time();var ready=new AtomicBoolean();
            try{
                NativeValidationMetadataIT.seed(f,source,target);var artifact=NativeValidationPdkCountIT.artifact("mongodb");var task=create(f,time,new ValidationSchedule.Cron("* * * * *","Asia/Shanghai"),artifact);
                f.startup=(saved,spec)->new NativeValidationOwnerReservations.StartupGate(true,()->ready.get()?ValidationRunLifecycle.Readiness.READY:ValidationRunLifecycle.Readiness.WAITING_FOR_INITIAL_LOAD);
                try(var runs=new NativeValidationRuns(f.owners,f.resources,f.process,f.timers,time,new io.tapstate.core.logging.SecretRedactor());var processors=new ValidationProcessorRegistry(f.member,()->{});
                        var router=new ValidationOwnerRouter(f.member,f.gate,()->WorkloadClaimFence.from(f.node),f.owners::readOwner,f.owners,
                                new NativeValidationCommands(f.owners,runs,f.member,processors,f.process,new NativeValidationPdkPlans(id->artifact,time)),()->{},Duration.ofSeconds(5));
                        var coordinator=new NativeValidationStartCoordinator(f.member,f.configuration,router,f.resources,f.process,()->{},Duration.ofSeconds(12),time)){
                    var facts=new MemoryValidationSchedules();
                    try(var scheduler=new NativeValidationScheduler(f.configuration,f.resources,f.process,()->coordinator,facts,time,new ValidationScheduleCalculator(),()->{})){
                        scheduler.start();await(()->fact(facts,coordinator,task,1).isPresent());
                        var manual=new ValidationOperation(coordinator.context(),"flow",task.taskId(),task.generation(),1,1,UUID.randomUUID());
                        try(var ignored=coordinator.start(manual)){}
                        await(()->f.tasks.read("flow",task.taskId()).orElseThrow().full().permission()!=null&&f.tasks.read("flow",task.taskId()).orElseThrow().full().permission().phase()==ValidationTaskStore.Phase.BORN);
                        time.now.set(Instant.parse("2026-10-29T00:01:00Z"));await(()->fact(facts,coordinator,task,1).map(value->value.state()==ValidationScheduleObservations.State.SKIPPED_BUSY).orElse(false));
                        assertThat(f.member.getJet().getJobs()).isEmpty();assertThat(f.tasks.read("flow",task.taskId()).orElseThrow().full().nextStartSequence()).isEqualTo(2);
                        try(var ignored=coordinator.stop(manual)){}
                        // A closed permission is not proof that the stopped actor released its control and report resources.
                        await(()->f.tasks.read("flow",task.taskId()).orElseThrow().full().permission().phase()==ValidationTaskStore.Phase.CLOSED
                                &&f.configuration.validationReports(()->{}).history("flow",task.taskId(),ValidationMode.FULL,new ValidationReports.Paging(0,10))
                                        .items().stream().anyMatch(row->row.reference().sequence()==manual.sequence()&&row.closed()&&row.terminal()==ValidationRunState.STOPPED)
                                &&f.resources.snapshot().metadataFrames()==0);
                        // Durable closure precedes physical drain; establish an idle run before advancing to another occurrence.
                        await(()->{try(var stopped=coordinator.read(manual)){return stopped.value().drain()==ValidationOperation.Drain.DRAINED;}});
                        time.now.set(Instant.parse("2026-10-29T00:03:10Z"));await(()->fact(facts,coordinator,task,1).map(value->value.state()==ValidationScheduleObservations.State.SKIPPED_LATE).orElse(false));
                        assertThat(f.member.getJet().getJobs()).isEmpty();
                        // The CLOSED permission can be visible while the original STOP still owns validation control.
                        await(() -> {
                            try (var response = coordinator.read(manual)) {
                                var status = response.value();
                                return "STOPPED".equals(status.state()) && status.retired()
                                        && status.drain() == ValidationOperation.Drain.DRAINED && !status.controlUnknown()
                                        && f.configuration.validationReports(() -> {}).history("flow", task.taskId(),
                                                ValidationMode.FULL, new ValidationReports.Paging(0, 10)).items().stream()
                                                .anyMatch(row -> row.reference().sequence() == manual.sequence()
                                                        && row.terminal() == ValidationRunState.STOPPED);
                            }
                        });
                        ready.set(true);time.now.set(Instant.parse("2026-10-29T00:04:00Z"));
                        awaitScheduledCompletion(f,facts,coordinator,task,Instant.parse("2026-10-29T00:04:00Z"),2,1);
                        assertThat(f.member.getJet().getJobs()).hasSize(1);
                        scheduler.close();time.now.set(Instant.parse("2026-10-29T00:10:10Z"));
                        try(var restarted=new NativeValidationScheduler(f.configuration,f.resources,f.process,()->coordinator,facts,time,new ValidationScheduleCalculator(),()->{})){
                            restarted.start();await(()->fact(facts,coordinator,task,1).map(value->value.state()==ValidationScheduleObservations.State.WAITING&&value.nextDue().equals(Instant.parse("2026-10-29T00:11:00Z"))).orElse(false));
                            // The stopped manual report and the completed scheduled report both remain in FULL history.
                            assertThat(f.configuration.validationReports(()->{}).history("flow",task.taskId(),ValidationMode.FULL,new ValidationReports.Paging(0,10)).total()).isEqualTo(2);
                            assertThat(f.tasks.read("flow",task.taskId()).orElseThrow().full().nextStartSequence()).isEqualTo(3);
                            time.now.set(Instant.parse("2026-10-29T00:11:00Z"));
                            awaitScheduledCompletion(f,facts,coordinator,task,Instant.parse("2026-10-29T00:11:00Z"),3,2);
                            assertThat(f.tasks.disableSchedule(new ValidationTaskStore.DisableSchedule(task,1,UUID.randomUUID()))).isEqualTo(ValidationTaskStore.Write.APPLIED);
                            time.now.set(Instant.parse("2026-10-29T00:12:00Z"));
                            await(()->fact(facts,coordinator,task,1).isEmpty());
                            assertThat(f.tasks.read("flow",task.taskId()).orElseThrow().full().nextStartSequence()).isEqualTo(4);assertThat(f.member.getJet().getJobs()).hasSize(2);
                        }
                    }
                }
            }finally{f.raw.getDatabase(source).drop();f.raw.getDatabase(target).drop();}
        }
    }
    private static void awaitScheduledCompletion(NativeValidationOwnerReservationsIT.Fixture fixture,
            MemoryValidationSchedules facts,NativeValidationStartCoordinator coordinator,
            ValidationReportAdmission.Task task,Instant occurrence,long sequence,long completed)throws Exception{
        try{
            await(()->fact(facts,coordinator,task,1).map(value->
                    value.state()==ValidationScheduleObservations.State.START_REQUESTED
                            &&occurrence.equals(value.lastDue())&&value.sequence()==sequence).orElse(false)
                    &&fixture.configuration.validationReports(()->{}).history("flow",task.taskId(),ValidationMode.FULL,
                            new ValidationReports.Paging(0,10)).items().stream()
                            .filter(row->row.terminal()==ValidationRunState.COMPLETED).count()==completed);
        }catch(org.awaitility.core.ConditionTimeoutException failed){
            throw new AssertionError("scheduled completion: due="+occurrence+"; fact="+fact(facts,coordinator,task,1)
                    +"; original="+observed(facts,coordinator,task,1)
                    +"; mode="+fixture.tasks.read("flow",task.taskId()).map(value->String.valueOf(value.full())).orElse("<absent>")
                    +"; resources="+fixture.resources.snapshot()
                    +"; reports="+fixture.configuration.validationReports(()->{}).history("flow",task.taskId(),ValidationMode.FULL,
                            new ValidationReports.Paging(0,10)),failed);
        }
    }
    private static ValidationReportAdmission.Task create(NativeValidationOwnerReservationsIT.Fixture f,Time time,ValidationSchedule schedule,io.tapstate.adapters.pdk.ConnectorRef artifact){
        var metadata=new NativeValidationMetadata(f.configuration,f.resources,id->artifact,time);
        try(var scope=metadata.inspect(new ValidationTaskStore.Selection("flow",List.of("out")),List.of(new ValidationSelectedDeclarations.Choice("orders","out","input","orders")),ValidationMethod.COUNT,Map.of(),time.instant().plusSeconds(30))){
            var comparison=ValidationTaskCompiler.compile(scope,Map.of(),null).comparison();var task=new ValidationReportAdmission.Task("cluster","flow","scheduled",UUID.randomUUID());
            var settings=new ValidationTaskStore.Settings(new ValidationTaskStore.Full(ValidationMethod.COUNT,1,schedule,true,10),new ValidationTaskStore.Incremental(0,10));
            assertThat(f.tasks.create(new ValidationTaskStore.Create(task,comparison,settings,UUID.randomUUID()))).isEqualTo(ValidationTaskStore.Write.APPLIED);return task;
        }
    }
    private static String observed(MemoryValidationSchedules facts,NativeValidationStartCoordinator coordinator,ValidationReportAdmission.Task task,long revision){
        var fact=fact(facts,coordinator,task,revision).orElse(null);
        if(fact==null||fact.command()==null||fact.sequence()<1)return "no-original";
        var operation=new ValidationOperation(coordinator.context(),task.pipelineId(),task.taskId(),task.generation(),revision,fact.sequence(),fact.command());
        try(var response=coordinator.read(operation)){return response.value().toString();}
        catch(RuntimeException refused){return refused.toString();}
    }
    private static Optional<ValidationScheduleObservations.Fact> fact(MemoryValidationSchedules facts,NativeValidationStartCoordinator coordinator,ValidationReportAdmission.Task task,long revision){
        var origin=coordinator.context();return facts.view(new ValidationScheduleObservations.Origin(origin.node(),origin.boot(),origin.member(),origin.incarnation())).read(task,revision);
    }
    private static ValidationOwnerRouter.Commands atDelivery(ValidationOwnerRouter.Commands commands, Time clock,
                                                              Duration delay) {
        if (delay.isZero()) return commands;
        return command -> {
            if (command.scheduledDue() != null) clock.now.set(command.scheduledDue().plus(delay));
            return commands.execute(command);
        };
    }
    private static HazelcastInstance peer(HazelcastInstance first){
        var config=new Config().setClusterName(first.getConfig().getClusterName());config.getJetConfig().setEnabled(true).setCooperativeThreadCount(4);
        config.addExecutorConfig(new ExecutorConfig(ValidationOwnerRouter.EXECUTOR).setPoolSize(1).setQueueCapacity(16));
        config.getMemberAttributeConfig().setAttribute(ClusterMembershipGate.NODE_ID_ATTRIBUTE,"peer").setAttribute(ClusterMembershipGate.BOOT_ID_ATTRIBUTE,"boot-peer");
        config.setProperty("hazelcast.logging.type","none").setProperty("hazelcast.phone.home.enabled","false").setProperty("hazelcast.shutdownhook.enabled","false")
                .setProperty("hazelcast.operation.thread.count","2").setProperty("hazelcast.operation.generic.thread.count","2").setProperty("hazelcast.io.input.thread.count","1").setProperty("hazelcast.io.output.thread.count","1").setProperty("hazelcast.partition.count","17");
        var network=config.getNetworkConfig();network.setPort(0).setPortAutoIncrement(false).getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        var join=network.getJoin();join.getMulticastConfig().setEnabled(false);join.getAutoDetectionConfig().setEnabled(false);join.getTcpIpConfig().setEnabled(true).addMember("127.0.0.1:"+first.getCluster().getLocalMember().getAddress().getPort());
        var peer=Hazelcast.newHazelcastInstance(config);await(()->first.getCluster().getMembers().size()==2&&peer.getCluster().getMembers().size()==2);return peer;
    }
    private static void await(java.util.function.BooleanSupplier predicate){org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(15)).pollInterval(Duration.ofMillis(100)).until(predicate::getAsBoolean);}
}
