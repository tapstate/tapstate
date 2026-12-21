package io.tapstate.app;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.engine.validation.ValidationLocalBudget;
import io.tapstate.spi.store.*;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.BiConsumer;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Real CONFIG/CACHE domains and native leases; reservation does not execute business validation. */
@RequiresDocker
class NativeValidationOwnerReservationsIT {
    @Container static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0")).withCommand("--replSet","docker-rs","--bind_ip_all","--setParameter","enableTestCommands=1");

    @Test void countAdmissionDoesNotDiscardAConfirmedPipelinePosition() {
        try (var f = new Fixture()) {
            var request = f.request("FULL", 1);
            var accepted = f.owners.reserve(request, true);
            assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var spec = new ValidationRunSpec(f.comparison, ValidationMode.FULL, ValidationMethod.COUNT);
            var identity = new ValidationRunIdentity(accepted.owner(), "task", request.run(), spec.mode(),
                    spec.fingerprint(), 1, "rules");
            var start = new ValidationReportAdmission.Start(f.task, 1, 1, request.command().toString(), identity);

            var bound = mock(StorageRuntime.Bound.class);
            when(bound.preparation()).thenReturn(f.configuration.bindings().cachePreparation().orElseThrow());
            when(bound.cache()).thenReturn(f.cache);
            var port = spy(new ThreeLayerStorePort(f.configuration, bound,
                    scope -> { throw new AssertionError("Monitoring cannot prepare Pipeline state"); }));
            var pipeline = (PipelineResource) f.configuration.artifacts().get("flow").orElseThrow();
            var source = (SourceResource) f.configuration.artifacts().get("input").orElseThrow();
            var chain = SourceCaptureResolution.forPipeline(pipeline, source, null).orElseThrow().chainId().value();
            var ack = new ChainPosition(new SourceOrder(1, 1), "confirmed-cdc-position");
            var offset = new ConsumerOffset(SrsConsumerId.of("flow", "input").value(), Map.of("orders", 1L),
                    ack, List.of(), null, 0L, Map.of("orders", ack), ConsumerProgressKind.DIRECT_SOURCE);
            var cursor = Optional.of(new SrsMeta(chain, ack, List.of(offset), List.of(), null, 1, null, true));
            var meta = mock(SrsMetaStore.class);
            doReturn(meta).when(port).meta();
            when(meta.read(chain)).thenReturn(cursor);
            var positions = new StoreBackedSinkPositions(port);
            var expected = Map.of("orders", ack.token());
            assertThat(positions.apply("flow")).containsExactlyEntriesOf(expected);

            try (var reservation = f.owners.take(start)) {
                var admission = reservation.access().countHandles().orElseThrow().admissions();
                var scope = port.scope("flow");
                var revision = f.configuration.configurationRevision();
                // Commit real validation admission after the monitor has fixed its scope and read the cursor.
                doAnswer(call -> {
                    var sample = cursor;
                    assertThat(admission.reserveAndOpen(new ValidationReportAdmission.Open(start, spec)))
                            .contains(ValidationReportAdmission.Reservation.RESERVED);
                    return sample;
                }).doReturn(cursor).when(meta).read(chain);

                var failure = catchThrowable(() -> assertThat(positions.apply("flow")).containsExactlyEntriesOf(expected));
                var observedRevision = f.configuration.configurationRevision();
                assertThat(observedRevision).isEqualTo(revision + 1);
                assertThat(port.scope("flow")).isEqualTo(scope);
                assertThat(positions.apply("flow")).containsExactlyEntriesOf(expected);
                assertThat(failure).as("Confirmed position through validation admission at CONFIG revision %s -> %s",
                        revision, observedRevision).isNull();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void concurrentConfigWritersPreserveValidationDependencyAdmission(boolean changeDependency) throws Exception {
        try (var f = new Fixture(); var worker = Executors.newSingleThreadExecutor()) {
            var flow = (PipelineResource) f.configuration.artifacts().get("flow").orElseThrow();
            var peer = new PipelineResource("other", null, flow.sources(), null, null, flow.serve(), null, null);
            f.configuration.artifacts().create(peer);
            var peerScope = new PipelineIntentScope(f.scope.clusterId(), f.scope.bindingVersion(), f.scope.cacheIncarnation(), peer.id(), 1);
            var intents = f.configuration.intents();
            assertThat(intents.compareAndSet(peerScope, 0, new DesiredState(peer.id(), PipelineState.RUNNING,
                    CanonicalHash.of(peer), false))).isTrue();
            var request = f.request("FULL", 1);
            var accepted = f.owners.reserve(request, true);
            assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var spec = new ValidationRunSpec(f.comparison, ValidationMode.FULL, ValidationMethod.COUNT);
            var identity = new ValidationRunIdentity(accepted.owner(), "task", request.run(), spec.mode(),
                    spec.fingerprint(), 1, "rules");
            var start = new ValidationReportAdmission.Start(f.task, 1, 1, request.command().toString(), identity);
            var writeReached = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var attempts = new AtomicInteger();
            var field = Class.forName("io.tapstate.adapters.mongostore.MongoCommandObservation").getDeclaredField("COLLECTIONS");
            field.setAccessible(true);
            @SuppressWarnings("unchecked")
            var commands = (ThreadLocal<BiConsumer<String, String>>) field.get(null);
            try (var reservation = f.owners.take(start)) {
                var admissions = reservation.access().countHandles().orElseThrow().admissions();
                var before = f.configuration.configurationRevision();
                var future = worker.submit(() -> {
                    commands.set((command, collection) -> {
                        if (command.equals("findAndModify") && collection.equals("configuration_version") && attempts.incrementAndGet() == 1) {
                            // Pause before Mongo acquires the version so the competing write commits first.
                            writeReached.countDown();
                            try {
                                assertThat(release.await(10, TimeUnit.SECONDS)).isTrue();
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                                throw new AssertionError(interrupted);
                            }
                        }
                    });
                    try { return admissions.reserveAndOpen(new ValidationReportAdmission.Open(start, spec)); }
                    finally { commands.remove(); }
                });
                try {
                    assertThat(writeReached.await(10, TimeUnit.SECONDS)).isTrue();
                    if (changeDependency) {
                        var input = (SourceResource) f.configuration.artifacts().get("input").orElseThrow();
                        var next = new SourceResource(input.id(), input.metadata(), input.connector(), Map.of("uri", "mongodb://business.invalid/changed"),
                                input.mode(), input.tables(), input.srs(), input.execution(), input.experimental());
                        assertThat(f.configuration.artifacts().replace(input.id(), CanonicalHash.of(input), next)).isEqualTo(ArtifactMutation.REPLACED);
                    } else {
                        assertThat(intents.compareAndSet(peerScope, 1, new DesiredState(peer.id(), PipelineState.STOPPED,
                                CanonicalHash.of(peer), false))).isTrue();
                    }
                } finally { release.countDown(); }
                assertThat(future.get(10, TimeUnit.SECONDS)).contains(changeDependency
                        ? ValidationReportAdmission.Reservation.STALE : ValidationReportAdmission.Reservation.RESERVED);
                assertThat(f.configuration.configurationRevision()).isEqualTo(before + (changeDependency ? 1 : 2));
                assertThat(f.tasks.read("flow", "task").orElseThrow().full().nextStartSequence()).isEqualTo(changeDependency ? 1 : 2);
                assertThat(attempts.get()).isOne();
            }
        }
    }

    @Test void aFatalStartupFailureSurvivesACompanionCleanupFailureAndReleasesThePipelineLock(){
        var fatal=new AssertionError("startup failed");var cleanup=new IllegalStateException("companion cleanup failed");
        var borrowed=new java.util.concurrent.atomic.AtomicReference<ValidationMemberResources.Metadata>();
        try(var f=new Fixture()){
            var pipelines=(Map<?,?>)org.springframework.test.util.ReflectionTestUtils.getField(f.owners,"pipelines");
            f.startup=(saved,spec)->{
                var pipeline=pipelines.get("flow");
                var operations=(Map<?,?>)org.springframework.test.util.ReflectionTestUtils.getField(pipeline,"operations");
                var reservation=operations.values().iterator().next();
                var original=(ValidationMemberResources.Metadata)org.springframework.test.util.ReflectionTestUtils.getField(reservation,"metadata");
                var companion=original.retainIfAlive();assertThat(companion).isNotNull();borrowed.set(companion);
                companion.whenCompanionReturns(()->{throw cleanup;});throw fatal;
            };
            try{
                var failed=catchThrowable(()->f.owners.reserve(f.request("FULL",1)));
                assertThat(failed).isSameAs(fatal);assertThat(failed.getSuppressed()).contains(cleanup);
                var pipeline=pipelines.get("flow");
                var operations=(Map<?,?>)org.springframework.test.util.ReflectionTestUtils.getField(pipeline,"operations");
                assertThat(operations).hasSize(1);
                assertThat(org.springframework.test.util.ReflectionTestUtils.getField(operations.values().iterator().next(),"unknown")).isEqualTo(true);
                assertThat(org.springframework.test.util.ReflectionTestUtils.getField(pipeline,"references")).isEqualTo(0);
                var lock=(java.util.concurrent.locks.ReentrantLock)org.springframework.test.util.ReflectionTestUtils.getField(pipeline,"lock");
                assertThat(lock.isLocked()).isFalse();assertThat(f.resources.snapshot().metadataFrames()).isEqualTo(1);
            }finally{var companion=borrowed.get();if(companion!=null)companion.close();}
        }
    }

    @Test void concurrentRootProducingReservationsCannotHoldEachOthersQuotaFrames()throws Exception{
        try(var f=new Fixture();var callers=Executors.newFixedThreadPool(2)){
            assertThat(f.tasks.update(new ValidationTaskStore.Update(f.task,1,f.comparison,ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN,1000),UUID.randomUUID()))).isEqualTo(ValidationTaskStore.Write.APPLIED);
            var other=new PipelineResource("other",null,List.of(SourceRef.spec("input",false)),null,null,
                    new ServeBlock.Inline("serving",FromRef.literal("orders"),List.of(new SyncElement("out","views",null,null,null)),null,null),null,null);
            assertThat(f.configuration.artifacts().create(other)).isEqualTo(ArtifactMutation.CREATED);
            var hashes=new TreeMap<>(f.comparison.dependencyHashes());hashes.remove("flow");hashes.put("other",CanonicalHash.of(other));
            var comparison=new ValidationTaskSpec("other",hashes,1,"rules",f.comparison.mappings());
            var task=new ValidationReportAdmission.Task("cluster","other","task",UUID.randomUUID());
            assertThat(f.tasks.create(new ValidationTaskStore.Create(task,comparison,ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN,1000),UUID.randomUUID()))).isEqualTo(ValidationTaskStore.Write.APPLIED);
            var first=new ValidationOwnerRouter.Request("flow","task",f.task.generation(),2,1,"FULL",UUID.randomUUID(),UUID.randomUUID().toString());
            var second=new ValidationOwnerRouter.Request("other","task",task.generation(),1,1,"FULL",UUID.randomUUID(),UUID.randomUUID().toString());
            var barrier=new CyclicBarrier(2);
            var a=callers.submit(()->{barrier.await();return f.owners.reserve(first);});
            var b=callers.submit(()->{barrier.await();return f.owners.reserve(second);});
            var results=List.of(a.get(10,TimeUnit.SECONDS),b.get(10,TimeUnit.SECONDS));
            assertThat(results).extracting(ValidationOwnerRouter.Result::outcome).containsExactlyInAnyOrder(ValidationOwnerRouter.Outcome.ACCEPTED,ValidationOwnerRouter.Outcome.CAPACITY);
            assertThat(f.resources.snapshot().metadataFrames()).isEqualTo(2);
        }
    }

    @Test void aPendingRootStartWaitsForMetadataCapacityWithoutDiscardingItsOriginalResponses()throws Exception {
        var reached=new CountDownLatch(1);var proceed=new CountDownLatch(1);var returned=new CountDownLatch(1);
        var maintenanceEntered=new CountDownLatch(1);var maintenanceExit=new CountDownLatch(1);
        var prepared=new CountDownLatch(1);
        var result=new java.util.concurrent.atomic.AtomicReference<ValidationOwnerRouter.Result>();
        try(var f=new Fixture()){
            f.startup=(saved,spec)->{prepared.countDown();return NativeValidationOwnerReservations.StartupGate.ready();};
            assertThat(f.tasks.update(new ValidationTaskStore.Update(f.task,1,f.comparison,ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN,1000),UUID.randomUUID()))).isEqualTo(ValidationTaskStore.Write.APPLIED);
            var local=new ValidationOwnerRouter.Local(){
                @Override public ValidationOwnerRouter.Result reserve(ValidationOwnerRouter.Request request){
                    reached.countDown();try{assertThat(proceed.await(5,TimeUnit.SECONDS)).isTrue();var value=f.owners.reserve(request);result.set(value);return value;}
                    catch(InterruptedException interrupted){Thread.currentThread().interrupt();throw new AssertionError(interrupted);}finally{returned.countDown();}
                }
                @Override public ValidationOwnerRouter.LocalReceipt receipt(ValidationOwnerRouter.Request request){return f.owners.receipt(request);}
            };
            try(var router=new ValidationOwnerRouter(f.member,f.gate,()->WorkloadClaimFence.from(f.node),f.owners::readOwner,local,
                    command->ValidationOwnerRouter.commandUnavailable(command,ValidationOwnerRouter.Outcome.UNKNOWN,null),()->{},Duration.ofSeconds(5),System::nanoTime,f.owners::readPreparedOwner);
                var coordinator=new NativeValidationStartCoordinator(f.member,f.configuration,router,f.resources,f.process,()->{})){
                var op=new io.tapstate.runtime.probe.ValidationOperation(coordinator.context(),"flow","task",f.task.generation(),2,1,UUID.randomUUID());
                try(var response=coordinator.start(op)){assertThat(response.value().outcome()).isEqualTo(io.tapstate.runtime.probe.ValidationOperation.Outcome.PENDING);}
                assertThat(reached.await(3,TimeUnit.SECONDS)).isTrue();
                CompletionStage<Void> maintenanceReleased;
                try(var maintenance=f.resources.admitMaintenanceControl()){
                    maintenanceReleased=maintenance.released();
                    maintenance.execute(()->{maintenanceEntered.countDown();try{assertThat(maintenanceExit.await(5,TimeUnit.SECONDS)).isTrue();f.tasks.read("flow","task");}
                        catch(InterruptedException interrupted){Thread.currentThread().interrupt();throw new AssertionError(interrupted);}});
                    assertThat(maintenanceEntered.await(2,TimeUnit.SECONDS)).isTrue();
                    try(var progress=coordinator.read(op)){
                        assertThat(progress.value().original()).isEqualTo(op);assertThat(f.resources.snapshot().metadataFrames()).isEqualTo(3);proceed.countDown();
                        assertThat(returned.await(1,TimeUnit.SECONDS)).as("A pending original must not become a disposed metadata refusal before its own paid responses return").isFalse();
                        assertThat(prepared.getCount()).as("retained startup remains pending while three paid frames are held").isEqualTo(1);
                    }finally{maintenanceExit.countDown();}
                }
                // Closing a submitted control is asynchronous. Observe its actual exit and propagate any
                // body failure before checking admission; a fixed Mongo round-trip budget is not a drain proof.
                maintenanceReleased.toCompletableFuture().get(30,TimeUnit.SECONDS);
                assertThat(prepared.await(30,TimeUnit.SECONDS)).as("the original retained bundle starts when sufficient capacity returns").isTrue();
                assertThat(returned.await(30,TimeUnit.SECONDS)).isTrue();assertThat(result.get().outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
                assertThat(f.tasks.read("flow","task").orElseThrow().full().nextStartSequence()).isEqualTo(1);
            }
        }finally{proceed.countDown();maintenanceExit.countDown();}
    }

    @Test void preparedOwnerObservationDoesNotPrepareOrWriteEitherStorageDomain() {
        try(var f=new Fixture()){
            f.configuration.prepareValidationAccess("flow", f.scope, f.cache, WorkloadClaimFence.from(f.node), () -> {});
            var before=storedRows(f);
            assertThat(f.owners.readPreparedOwner("flow")).isPresent();
            assertThat(storedRows(f)).isEqualTo(before);
            assertThatThrownBy(()->f.owners.readPreparedOwner("not-prepared")).isInstanceOf(io.tapstate.core.common.TapstateException.class);
            assertThat(storedRows(f)).isEqualTo(before);
            assertThat(f.resources.snapshot().metadataFrames()).isZero();
        }
    }
    private static Map<String,List<Document>> storedRows(Fixture f){
        var result=new TreeMap<String,List<Document>>();
        for(var database:List.of(f.configName,f.cacheName)){
            var db=f.raw.getDatabase(database);
            for(var collection:db.listCollectionNames())result.put(database+"/"+collection,db.getCollection(collection).find().into(new ArrayList<>()));
        }
        return result;
    }

    @Test void anActivationWinningItsMonitorCannotBeReportedAsAnUnusedDisposedReceipt()throws Exception{
        var entered=new CountDownLatch(1);var release=new CountDownLatch(1);var stops=new AtomicInteger();
        try(var f=new Fixture()){
            var request=f.request("FULL",1);var accepted=f.owners.reserve(request);assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var reservation=f.owners.take(f.owners.original(request,accepted.owner()));var allocation=reservation.resources();
            f.localGuard=()->{if(Thread.currentThread().getName().equals("receipt-activate")){
                entered.countDown();try{assertThat(release.await(5,TimeUnit.SECONDS)).isTrue();}catch(InterruptedException interrupted){throw new AssertionError(interrupted);}}};
            var activation=new FutureTask<Void>(()->{reservation.activate(stops::incrementAndGet);return null;});
            var reading=new FutureTask<ValidationOwnerRouter.LocalReceipt>(()->f.owners.receipt(request));
            var actor=new Thread(activation,"receipt-activate");var reader=new Thread(reading,"receipt-reader");
            try{
                actor.start();assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();reader.start();
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(2)).until(()->reader.getState()==Thread.State.BLOCKED);
                release.countDown();activation.get(2,TimeUnit.SECONDS);var receipt=reading.get(2,TimeUnit.SECONDS);
                assertThat(receipt.disposed()).isFalse();assertThat(receipt.result().outcome()).isEqualTo(ValidationOwnerRouter.Outcome.UNKNOWN);
            }finally{release.countDown();actor.join(5000);reader.join(5000);f.localGuard=()->{};
                reservation.close();allocation.close();allocation.processorsExited();reservation.releaseAfterKnownTerminal();}
            assertThat(stops).hasValue(1);
        }finally{release.countDown();}
    }
    @Test void nativeFullAndIncrementalReservationsReuseOneAdvancedOwnerWithoutLaunchTickets() {
        try (var f = new Fixture()) {
            var full = f.request("FULL", 1); var first = f.owners.reserve(full);
            assertThat(first.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var inc = f.owners.reserve(f.request("INCREMENTAL", 1));
            assertThat(inc.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED); assertThat(inc.owner()).isEqualTo(first.owner());
            assertThat(f.owners.reserve(full).owner()).isEqualTo(first.owner());
            var stored = f.owners.readOwner("flow").orElseThrow(); assertThat(ValidationClaims.owner("flow", stored.claim())).isEqualTo(first.owner());
            assertThat(stored.claim().executionNodeIds()).containsExactly("node");
            var task = f.tasks.read("flow", "task").orElseThrow(); assertThat(task.full().permission()).isNull(); assertThat(task.incremental().permission()).isNull();
            assertThat(f.configuration.preparations().read("flow").orElseThrow().phase()).isEqualTo(PipelinePreparation.Phase.UNASSIGNED);
            assertThat(f.raw.getDatabase(f.cacheName).getCollection("pipeline_state").countDocuments()).isZero();
            assertThat(f.resources.snapshot().metadataFrames()).isEqualTo(3);
        }
    }

    @Test void capacityRefusalHappensBeforeNativeValidationClaimCreation() {
        try (var f = new Fixture()) {
            var held = new ArrayList<ValidationMemberResources.Run>();
            for (int index = 0; index < 2; index++) held.add(f.resources.admit(new ValidationRunIdentity(new ValidationOwner("cluster", "other", "node", "boot", 1, 1, 1),
                    "other", "held-" + index, ValidationMode.FULL, "spec", 1, "rules"), new ValidationLocalBudget.Amount(1024, 1, 0, 0), 1, () -> {}));
            var original=f.request("FULL", 1);
            assertThat(f.owners.reserve(original).outcome()).isEqualTo(ValidationOwnerRouter.Outcome.CAPACITY);
            assertThat(f.owners.receipt(original).disposed()).isTrue();
            assertThat(f.resources.snapshot().metadataFrames()).isZero();
            assertThat(f.raw.getDatabase(f.cacheName).getCollection("workload_claims").countDocuments(new Document("_id.resourceType", "VALIDATION"))).isZero();
            held.forEach(value -> { value.close(); value.processorsExited(); });
            assertThat(f.owners.reserve(f.request("FULL", 1)).outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
        }
    }

    @Test void aReplacementContextEndsOldMetadataUnderANewTenureWithoutResumingItsRun() {
        replacementClosesOriginalRun(false);
    }

    @Test void manualCountReplacementClosesAnOldOpenReportAndRunningSlot() {
        replacementClosesOriginalRun(true);
    }

    @Test void aCommittedTakeoverStillSuppliesTheOriginalFailureWhenItsReplyIsLost() {
        try (var f = new Fixture(Duration.ofSeconds(2));
                var facts = new NativeValidationAlertFacts(f.configuration,()->{},new io.tapstate.core.logging.SecretRedactor())) {
            var request = f.request("FULL", 1);
            var accepted = f.owners.reserve(request);
            assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var spec = new ValidationRunSpec(f.comparison, ValidationMode.FULL, ValidationMethod.COUNT);
            var identity = new ValidationRunIdentity(accepted.owner(), "task", request.run(), spec.mode(), spec.fingerprint(), 1, "rules");
            var start = new ValidationReportAdmission.Start(f.task, 1, 1, request.command().toString(), identity);
            var original = new ValidationControlStore.Run(identity, 1, start, spec);
            var node = WorkloadClaimFence.from(f.node);
            var access = f.configuration.loadValidationAccess("flow", f.scope, f.cache, () -> {});
            assertThat(access.admissions().reserve(start)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            assertThat(access.control().join(original)).isEqualTo(ValidationControlStore.Join.JOINED);
            assertThat(access.admissions().open(new ValidationReportAdmission.Open(start, spec))).isEqualTo(ValidationReportAdmission.Birth.CREATED);
            f.owners.close(); f.resources.close();

            try (var resources = f.process.bind("cluster", "node", "boot", 4, () -> {});
                    var replacement = f.owner(resources, facts)) {
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).until(()->replacement.readPreparedOwner("flow")
                        .filter(value->!value.leased()).isPresent());
                var lost = new java.util.concurrent.atomic.AtomicBoolean();
                f.localGuard = () -> {
                    if (!lost.get() && StackWalker.getInstance().walk(frames -> frames.anyMatch(frame ->
                            frame.getClassName().endsWith(".MongoValidationControlStore") && frame.getMethodName().equals("terminateLostOwner")))
                            && access.history().terminal(node,original).isPresent() && lost.compareAndSet(false,true))
                        throw new io.tapstate.core.common.TapstateException(ValidationError.READ_FAILED,Map.of("table","lost takeover reply"),null);
                };
                var refusal=replacement.reserve(f.request("FULL",2));
                assertThat(refusal.outcome()).isIn(ValidationOwnerRouter.Outcome.REJECTED,ValidationOwnerRouter.Outcome.UNKNOWN);
                assertThat(refusal.reasonCode()).isEqualTo(ValidationError.READ_FAILED.code());
                assertThat(lost).isTrue();
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).until(()->facts.snapshot().failures().size()==1);
                var ended=access.history().terminal(node,original).orElseThrow();
                assertThat(ended.state()).isEqualTo(ValidationRunState.FAILED);
                assertThat(facts.snapshot().failures()).singleElement().satisfies(failure->{
                    assertThat(failure.original()).isEqualTo(start);
                    assertThat(failure.occurredAt()).isEqualTo(ended.endedAt());
                    assertThat(failure.source()).isEqualTo(NativeValidationAlertFacts.Source.SUCCESSOR);
                });
            }
        }
    }

    @Test void manualColumnReplacementClosesAnOldOpenReportAndRunningSlot() {
        replacementClosesOriginalRun(false, true);
    }

    private void replacementClosesOriginalRun(boolean manualCount) {
        replacementClosesOriginalRun(manualCount, false);
    }

    private void replacementClosesOriginalRun(boolean manualCount, boolean columns) {
        try (var f = new Fixture(Duration.ofSeconds(2))) {
            var method = columns ? ValidationMethod.FULL_COLUMN : ValidationMethod.COUNT;
            long revision = columns ? 2 : 1;
            if (columns) assertThat(f.tasks.update(new ValidationTaskStore.Update(f.task, 1, f.comparison,
                    ValidationTaskStore.Settings.defaults(method, 1000), UUID.randomUUID())))
                    .isEqualTo(ValidationTaskStore.Write.APPLIED);
            var request = new ValidationOwnerRouter.Request("flow", "task", f.task.generation(), revision, 1, "FULL",
                    UUID.randomUUID(), UUID.randomUUID().toString());
            var accepted = f.owners.reserve(request);
            assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var spec = new ValidationRunSpec(f.comparison, ValidationMode.FULL, method);
            var identity = new ValidationRunIdentity(accepted.owner(), "task", request.run(), spec.mode(), spec.fingerprint(), 1, "rules");
            var start = new ValidationReportAdmission.Start(f.task, revision, 1, request.command().toString(), identity);
            var access = f.configuration.prepareValidationAccess("flow", f.scope, f.cache, WorkloadClaimFence.from(f.node), () -> {});
            assertThat(access.admissions().reserve(start)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            var old = new ValidationControlStore.Run(identity, 1, start, spec); assertThat(access.control().join(old)).isEqualTo(ValidationControlStore.Join.JOINED);
            access.admissions().open(new ValidationReportAdmission.Open(start, spec));
            f.owners.close(); f.resources.close();
            var resources = f.process.bind("cluster", "node", "boot", 4, () -> {});
            try (var facts = new NativeValidationAlertFacts(f.configuration,()->{},new io.tapstate.core.logging.SecretRedactor());
                    var replacement = f.owner(resources,facts)) {
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).until(()->replacement.readOwner("flow")
                        .filter(value->!value.leased()).isPresent());
                var reserved=new java.util.concurrent.atomic.AtomicReference<ValidationOwnerRouter.Result>();
                try(var router=new ValidationOwnerRouter(f.member,f.gate,()->WorkloadClaimFence.from(f.node),replacement::readOwner,
                        new ValidationOwnerRouter.Local(){
                            @Override public ValidationOwnerRouter.Result reserve(ValidationOwnerRouter.Request next) {
                                return reserve(next, false);
                            }
                            @Override public ValidationOwnerRouter.Result reserve(ValidationOwnerRouter.Request next, boolean manualFull) {
                                var result = replacement.reserve(next, manualCount && manualFull);
                                reserved.set(result);
                                return result;
                            }
                            @Override public ValidationOwnerRouter.Result reserveManualRows(ValidationOwnerRouter.Request next) {
                                var result = replacement.reserveManualRows(next);
                                reserved.set(result);
                                return result;
                            }
                            @Override public ValidationOwnerRouter.LocalReceipt receipt(ValidationOwnerRouter.Request next){return replacement.receipt(next);}
                        },command->ValidationOwnerRouter.commandUnavailable(command,ValidationOwnerRouter.Outcome.UNKNOWN,null),()->{},Duration.ofSeconds(5),System::nanoTime,replacement::readPreparedOwner);
                        var coordinator=new NativeValidationStartCoordinator(f.member,f.configuration,router,resources,f.process,()->{})){
                    var operation=new io.tapstate.runtime.probe.ValidationOperation(coordinator.context(),"flow","task",f.task.generation(),revision,2,UUID.randomUUID());
                    try(var response=coordinator.start(operation)){
                        assertThat(response.value().outcome()).isIn(io.tapstate.runtime.probe.ValidationOperation.Outcome.PENDING,
                                io.tapstate.runtime.probe.ValidationOperation.Outcome.ACCEPTED);
                    }
                    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).until(()->reserved.get()!=null);
                    var next=reserved.get();assertThat(next.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
                assertThat(next.owner().claimGeneration()).isGreaterThan(accepted.owner().claimGeneration());
                assertThat(next.owner().executionGeneration()).isGreaterThan(accepted.owner().executionGeneration());
                var current = f.configuration.prepareValidationAccess("flow", f.scope, f.cache, WorkloadClaimFence.from(f.node), () -> {});
                var ended = current.control().read(next.owner(), old).orElseThrow(); assertThat(ended.retired()).isTrue(); assertThat(ended.state()).isEqualTo(ValidationRunState.FAILED);
                assertThat(f.tasks.read("flow", "task").orElseThrow().full().permission().phase()).isEqualTo(ValidationTaskStore.Phase.CLOSED);
                assertThat(current.control().snapshot(next.owner()).active()).isEmpty();
                assertThat(f.raw.getDatabase(f.configName).getCollection("validation_reports").find().first()).containsEntry("closed", true);
                assertThat(f.tasks.read("flow","task").orElseThrow().full().nextStartSequence()).isEqualTo(2);
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).until(()->facts.snapshot().failures().size()==1);
                try(var delayed=new NativeValidationAlertFacts(f.configuration,()->{},new io.tapstate.core.logging.SecretRedactor())){
                    var reads=new AtomicInteger();
                    delayed.takeover(old.admission().task(), ()->reads.incrementAndGet()==1?Optional.empty():
                            current.history().terminal(WorkloadClaimFence.from(f.node),old));
                    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5))
                            .until(()->delayed.snapshot().complete()&&delayed.snapshot().failures().size()==1);
                    assertThat(reads).hasValue(2);
                    assertThat(delayed.snapshot().failures()).isEqualTo(facts.snapshot().failures());
                }
                assertThat(facts.snapshot().failures()).singleElement().satisfies(failure->{
                    assertThat(failure.occurrence().task()).isEqualTo(f.task);
                    assertThat(failure.occurrence().command()).isEqualTo(request.command().toString());
                    assertThat(failure.runId()).isEqualTo(old.identity().runId());
                    assertThat(failure.original()).isEqualTo(start);
                    assertThat(failure.occurredAt()).isEqualTo(ended.endedAt());
                    assertThat(failure.errorCode()).isEqualTo(ValidationError.UNEXPECTED_FAILURE.code());
                    assertThat(failure.source()).isEqualTo(NativeValidationAlertFacts.Source.SUCCESSOR);
                });
                }
            }
        }
    }

    private static ValidationReportAdmission.Start reserveColumns(Fixture f, int sequence) {
        var request = new ValidationOwnerRouter.Request("flow", "task", f.task.generation(), 2, sequence, "FULL",
                UUID.randomUUID(), UUID.randomUUID().toString());
        var accepted = f.owners.reserveManualRows(request);
        assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
        return f.owners.original(request, accepted.owner());
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,false", "true,false", "false,true"})
    void aLegacyHistoryMirrorCannotBlockTheNextDirectColumnStart(boolean manual, boolean previouslyWritten) throws Exception {
        try (var f = new Fixture()) {
            assertThat(f.configuration.operatorValidationWritesEnabled()).isFalse();
            assertThat(f.tasks.update(new ValidationTaskStore.Update(f.task, 1, f.comparison,
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN, 1000), UUID.randomUUID())))
                    .isEqualTo(ValidationTaskStore.Write.APPLIED);
            var start = reserveColumns(f, 1);
            var ref = new ValidationReports.Reference("flow", "task", ValidationMode.FULL, start.run().runId(), f.task.generation(), 1);
            var reports = f.configuration.validationReports(() -> {});
            try (var held = f.owners.take(start);
                 var permit = previouslyWritten ? IsolatedValidationWrites.open(MONGO, f.suffix, f.configuration, f.cache) : null) {
                var access = held.access();
                var run = new ValidationControlStore.Run(start.run(), held.countingGeneration(), start, held.spec());
                var control = access.control();
                assertThat(access.admissions().reserve(start)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
                assertThat(control.join(run)).isEqualTo(ValidationControlStore.Join.JOINED);
                assertThat(access.admissions().open(new ValidationReportAdmission.Open(start, held.spec())))
                        .isEqualTo(ValidationReportAdmission.Birth.CREATED);
                held.activate(() -> {});
                var stopped = manual ? control.transition(new ValidationControlStore.Transition(run,
                        ValidationRunState.STARTING, ValidationRunState.STOPPING, true)) : control.latchProblemLimit(run);
                assertThat(stopped).isEqualTo(ValidationControlStore.Mutation.APPLIED);
                access.admissions().close(start);
                assertThat(control.transition(new ValidationControlStore.Transition(run, ValidationRunState.STOPPING,
                        ValidationRunState.STOPPED))).isEqualTo(ValidationControlStore.Mutation.APPLIED);
                assertThat(control.retire(new ValidationControlStore.Retirement(run, run.report(), ValidationRunState.STOPPED)))
                        .isEqualTo(ValidationControlStore.Mutation.APPLIED);
                var known = control.read(start.run().owner(), run).orElseThrow();
                assertThat(reports.mirror(new ValidationReports.TerminalMirror(known, java.time.Instant.EPOCH, null, null)))
                        .isEqualTo(ValidationReports.Mirror.APPLIED);
                held.resources().processorsExited();
                held.releaseAfterKnownTerminal();
            }
            // A legacy history writer replaces the entire terminal document with its known fields.
            var rows = f.raw.getDatabase(f.configName).getCollection("validation_reports");
            var id = new Document("_id.runId", start.run().runId()).append("openVersion", start.sequence());
            var terminal = rows.find(id).first().get("terminalMetadata", Document.class);
            var legacy = new Document(terminal);
            legacy.remove("stopReason");
            assertThat(rows.updateOne(id, new Document("$set", new Document("terminalMetadata", legacy))).getMatchedCount()).isOne();
            var before = reports.find(ref).orElseThrow();
            assertThat(before.terminal()).isEqualTo(ValidationRunState.STOPPED);
            assertThat(before.observationsVisible()).isFalse();
            try (var next = f.owners.take(reserveColumns(f, 2))) {
                assertThat(next.countingGeneration()).isGreaterThan(1L);
                assertThat(reports.find(ref)).contains(before);
            }
            var runs = f.raw.getDatabase(f.cacheName).getCollection("validation_runs");
            var retained = runs.find(new Document("_id.runId", start.run().runId())).first();
            if (previouslyWritten) {
                assertThat(terminal).containsEntry("stopReason", "PROBLEM_LIMIT");
                assertThat(retained).containsEntry("stopReason", "PROBLEM_LIMIT");
            } else {
                assertThat(terminal).doesNotContainKey("stopReason");
                assertThat(retained).doesNotContainKey("stopReason");
            }
        }
    }

    @Test void consecutiveColumnRunsAdvanceOwnershipAndReleaseEachQuota() {
        try (var f = new Fixture(); var runs = new NativeValidationRuns(f.owners, f.resources, f.process, f.timers)) {
            assertThat(f.tasks.update(new ValidationTaskStore.Update(f.task, 1, f.comparison,
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN, 1000), UUID.randomUUID())))
                    .isEqualTo(ValidationTaskStore.Write.APPLIED);
            ValidationOwner previous = null;
            for (int sequence = 1; sequence <= 2; sequence++) {
                var start = reserveColumns(f, sequence);
                var identity = start.run();
                if (previous != null) {
                    assertThat(identity.owner().claimGeneration()).isGreaterThan(previous.claimGeneration());
                    assertThat(identity.owner().executionGeneration()).isGreaterThan(previous.executionGeneration());
                    var old = previous;
                    var control = f.owners.take(start).access().control();
                    assertThatThrownBy(() -> control.snapshot(old)).isInstanceOf(TapstateException.class);
                }
                runs.start(start, new ValidationRunLifecycle.Activation() {
                    public ValidationRunLifecycle.Readiness readiness() { return ValidationRunLifecycle.Readiness.READY; }
                    public ValidationRunLifecycle.Execution create() {
                        return new ValidationRunLifecycle.Execution() {
                            public ValidationRunIdentity identity() { return identity; }
                            public void start() {}
                            public void cancel() {}
                            public ValidationRunLifecycle.Progress progress() {
                                return new ValidationRunLifecycle.Progress(true, true, true, null);
                            }
                        };
                    }
                });
                var ref = new ValidationReports.Reference("flow", "task", ValidationMode.FULL, identity.runId(), f.task.generation(), sequence);
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(15)).until(() ->
                        f.resources.snapshot().metadataFrames() == 0 && f.resources.snapshot().processors() == 0
                        && f.resources.snapshot().processReserved().isEmpty()
                        && f.configuration.validationReports(() -> {}).find(ref)
                                .filter(report -> report.closed() && report.terminal() == ValidationRunState.COMPLETED).isPresent());
                previous = identity.owner();
            }
        }
    }

    @Test void revokedPreparationInvalidatesAllRetainedManualHandles() {
        try (var f = new Fixture()) {
            assertThat(f.tasks.update(new ValidationTaskStore.Update(f.task, 1, f.comparison,
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN, 1000), UUID.randomUUID())))
                    .isEqualTo(ValidationTaskStore.Write.APPLIED);
            var start = reserveColumns(f, 1);
            try (var held = f.owners.take(start)) {
                var handles = held.access().manualRowsHandles();
                var run = new ValidationControlStore.Run(start.run(), held.countingGeneration(), start, held.spec());
                var generations = f.raw.getDatabase(f.configName).getCollection("operator_generations");
                var id = new Document("_id", "flow");
                var previous = generations.find(id).first();
                assertThat(generations.deleteOne(id).getDeletedCount()).isOne();
                try {
                    assertThatThrownBy(() -> handles.admissions().reserve(start)).isInstanceOf(TapstateException.class);
                    assertThatThrownBy(() -> handles.control().join(run)).isInstanceOf(TapstateException.class);
                    assertThatThrownBy(() -> handles.reports().history("flow", "task", ValidationMode.FULL,
                            new ValidationReports.Paging(0, 1))).isInstanceOf(TapstateException.class);
                } finally {
                    generations.insertOne(previous);
                }
                assertThat(f.tasks.read("flow", "task").orElseThrow().full().permission()).isNull();
                assertThat(handles.control().snapshot(start.run().owner()).active()).isEmpty();
            }
        }
    }

    @Test void closingTheOriginalPermissionAfterCacheCommitCannotConfirmRunning() throws Exception {
        try (var f = new Fixture()) {
            assertThat(f.tasks.update(new ValidationTaskStore.Update(f.task, 1, f.comparison,
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN, 1000), UUID.randomUUID())))
                    .isEqualTo(ValidationTaskStore.Write.APPLIED);
            var start = reserveColumns(f, 1);
            try (var held = f.owners.take(start)) {
                var handles = held.access().manualRowsHandles();
                var admission = handles.admissions();
                var control = handles.control();
                var run = new ValidationControlStore.Run(start.run(), held.countingGeneration(), start, held.spec());
                assertThat(admission.reserve(start)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
                assertThat(control.join(run)).isEqualTo(ValidationControlStore.Join.JOINED);
                assertThat(admission.open(new ValidationReportAdmission.Open(start, held.spec())))
                        .isEqualTo(ValidationReportAdmission.Birth.CREATED);
                var field = Class.forName("io.tapstate.adapters.mongostore.MongoCommandObservation").getDeclaredField("COLLECTIONS");
                field.setAccessible(true);
                @SuppressWarnings("unchecked")
                var observer = (ThreadLocal<BiConsumer<String, String>>) field.get(null);
                var phase = new AtomicInteger();
                var thread = Thread.currentThread();
                observer.set((command, collection) -> {
                    if (command.equals("findAndModify") && collection.equals("workload_claims")) phase.compareAndSet(0, 1);
                    if (command.equals("commitTransaction")) phase.compareAndSet(1, 2);
                });
                f.localGuard = () -> {
                    if (Thread.currentThread() == thread && phase.compareAndSet(2, 3)) admission.close(start);
                };
                var begin = new ValidationControlStore.Transition(run, ValidationRunState.STARTING, ValidationRunState.RUNNING);
                try { assertThatThrownBy(() -> control.transition(begin)).isInstanceOf(TapstateException.class); }
                finally { f.localGuard = () -> {}; observer.remove(); }
                assertThat(phase).hasValue(3);
                var owner = start.run().owner();
                assertThat(control.read(owner, run).orElseThrow().state()).isEqualTo(ValidationRunState.RUNNING);
                assertThat(f.tasks.read("flow", "task").orElseThrow().full().permission().phase()).isEqualTo(ValidationTaskStore.Phase.CLOSED);
                control.transition(new ValidationControlStore.Transition(run, ValidationRunState.RUNNING, ValidationRunState.STOPPING));
                control.transition(new ValidationControlStore.Transition(run, ValidationRunState.STOPPING, ValidationRunState.STOPPED));
                assertThat(control.retire(new ValidationControlStore.Retirement(run, run.report(), ValidationRunState.STOPPED)))
                        .isEqualTo(ValidationControlStore.Mutation.APPLIED);
                assertThat(control.snapshot(owner).active()).isEmpty();
            }
        }
    }

    @Test void manualColumnStartRequiresBothTheOriginalPermissionAndReportBirth() {
        try (var f = new Fixture()) {
            assertThat(f.tasks.update(new ValidationTaskStore.Update(f.task, 1, f.comparison,
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN, 1000), UUID.randomUUID())))
                    .isEqualTo(ValidationTaskStore.Write.APPLIED);
            var request = new ValidationOwnerRouter.Request("flow", "task", f.task.generation(), 2, 1, "FULL",
                    UUID.randomUUID(), UUID.randomUUID().toString());
            var accepted = f.owners.reserveManualRows(request);
            assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var start = f.owners.original(request, accepted.owner());
            try (var reservation = f.owners.take(start)) {
                var control = reservation.startControl();
                var run = new ValidationControlStore.Run(start.run(), reservation.countingGeneration(), start, reservation.spec());
                assertThat(reservation.access().countHandles()).isEmpty();
                assertThatThrownBy(() -> control.join(run)).isInstanceOf(TapstateException.class);
                var admission = reservation.access().admissions();
                assertThat(admission.reserve(start)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
                assertThat(control.join(run)).isEqualTo(ValidationControlStore.Join.JOINED);
                var begin = new ValidationControlStore.Transition(run, ValidationRunState.STARTING, ValidationRunState.RUNNING);
                assertThatThrownBy(() -> control.transition(begin)).isInstanceOf(TapstateException.class);
                assertThat(control.read(accepted.owner(), run).orElseThrow().state()).isEqualTo(ValidationRunState.STARTING);
                assertThat(admission.open(new ValidationReportAdmission.Open(start, reservation.spec())))
                        .isEqualTo(ValidationReportAdmission.Birth.CREATED);
                assertThat(control.transition(begin)).isEqualTo(ValidationControlStore.Mutation.APPLIED);
                var current = reservation.access().claims();
                var key = ValidationClaims.key("cluster", "flow");
                var next = current.acquireValidationExecution(key, f.node.owner(), 1, Duration.ofMinutes(5)).orElseThrow();
                assertThat(next.executionGeneration()).isGreaterThan(accepted.owner().executionGeneration());
                assertThatThrownBy(() -> control.transition(begin)).isInstanceOf(TapstateException.class);
            }
        }
    }

    @Test void manualCountHintCannotGrantANonCountTask() {
        try (var f = new Fixture()) {
            assertThat(f.tasks.update(new ValidationTaskStore.Update(f.task, 1, f.comparison,
                    ValidationTaskStore.Settings.defaults(ValidationMethod.FULL_COLUMN, 1000), UUID.randomUUID())))
                    .isEqualTo(ValidationTaskStore.Write.APPLIED);
            var request = new ValidationOwnerRouter.Request("flow", f.task.taskId(), f.task.generation(), 2, 1, "FULL",
                    UUID.randomUUID(), UUID.randomUUID().toString());
            assertThat(f.owners.reserve(request, true).outcome()).isEqualTo(ValidationOwnerRouter.Outcome.REJECTED);
            var mapping = f.raw.getDatabase(f.configName).getCollection("operator_generations").find(new Document("_id", "flow")).first();
            assertThat(mapping.get("validationPreparation", Document.class)).containsEntry("phase", "UNASSIGNED");
        }
    }

    @Test void countExecutionAcquisitionCannotTakeALiveForeignLeaseOrReuseAGeneration() {
        try (var f = new Fixture()) {
            var access = f.configuration.prepareValidationAccess("flow", f.scope, f.cache,
                    WorkloadClaimFence.from(f.node), () -> {});
            var claims = access.claims();
            var key = ValidationClaims.key("cluster", "flow");
            var original = claims.acquireValidationExecution(key, f.node.owner(), 1, Duration.ofSeconds(30)).orElseThrow();
            assertThat(claims.acquireValidationExecution(key, new WorkloadOwner("other", "other-boot"), 1,
                    Duration.ofSeconds(30))).isEmpty();
            var successor = claims.acquireValidationExecution(key, f.node.owner(), 1, Duration.ofSeconds(30)).orElseThrow();
            assertThat(successor.claimGeneration()).isEqualTo(original.claimGeneration() + 1);
            assertThat(successor.executionGeneration()).isEqualTo(original.executionGeneration() + 1);
            assertThat(claims.release(original)).isFalse();
            assertThat(claims.read(key)).hasValueSatisfying(value -> assertThat(value.claim()).isEqualTo(successor));
        }
    }

    @Test void aProvenNewPipelineLifetimeUsesNewPreparationWithoutRestartingTheMemberContext() {
        try (var f = new Fixture()) {
            var oldRequest = f.request("FULL", 1); var old = f.owners.reserve(oldRequest);
            assertThat(old.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var definition = f.configuration.artifacts().get("flow").orElseThrow();
            var intent = new PipelineIntentScope("cluster", f.scope.bindingVersion(), f.scope.cacheIncarnation(), "flow", 1);
            var retirements = f.configuration.retirements();
            var pending = retirements.begin(new PipelineRetirementRequest(UUID.randomUUID().toString(), intent, CanonicalHash.of(definition), Optional.empty()));
            assertThat(f.configuration.retireValidation(pending, f.cache, WorkloadClaimFence.from(f.node), () -> {})).isTrue();
            var receipt = f.cache.pipelineRetirements(f.scope, () -> {}).retire(pending, WorkloadClaimFence.from(f.node));
            for (var notes : f.configuration.requiredNotes().retirements(intent, pending.request().operationId())) {
                assertThat(notes.origin()).isEmpty(); notes.completeAfterVerifiedRelease();
            }
            retirements.complete(receipt); f.configuration.artifacts().create(definition);
            var mappings = f.raw.getDatabase(f.configName).getCollection("operator_generations");
            var flow = new Document("_id", "flow");
            var unassigned = mappings.find(flow).first();
            assertThat(f.owners.reserve(oldRequest).outcome()).isNotEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            assertThat(mappings.find(flow).first()).isEqualTo(unassigned);
            var task = new ValidationReportAdmission.Task("cluster", "flow", "replacement-task", UUID.randomUUID());
            assertThat(f.tasks.create(new ValidationTaskStore.Create(task, f.comparison, ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT, 1000), UUID.randomUUID())))
                    .isEqualTo(ValidationTaskStore.Write.APPLIED);
            var request = new ValidationOwnerRouter.Request("flow", task.taskId(), task.generation(), 1, 1, "FULL", UUID.randomUUID(), UUID.randomUUID().toString());
            var accepted = f.owners.reserve(request);
            assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            assertThat(accepted.owner().claimGeneration()).isGreaterThan(old.owner().claimGeneration());
            assertThat(f.owners.reserve(oldRequest).outcome()).isNotEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
        }
    }

    @Test void cancellationCompetesWithActivationWithoutLosingTheOriginalStopCallback() throws Exception {
        try (var f = new Fixture()) {
            var request = f.request("FULL", 1); var accepted = f.owners.reserve(request);
            assertThat(accepted.outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            var spec = new ValidationRunSpec(f.comparison, ValidationMode.FULL, ValidationMethod.COUNT);
            var run = new ValidationRunIdentity(accepted.owner(), "task", request.run(), spec.mode(), spec.fingerprint(), 1, "rules");
            var reservation = f.owners.take(new ValidationReportAdmission.Start(f.task, 1, 1, request.command().toString(), run));
            var reservedResources = reservation.resources();
            var inGuard = new CountDownLatch(1); var leaveGuard = new CountDownLatch(1); var checks = new AtomicInteger(); var stops = new AtomicInteger();
            f.localGuard = () -> {
                if (Thread.currentThread().getName().equals("reservation-activate") && checks.incrementAndGet() == 2) {
                    inGuard.countDown(); try { assertThat(leaveGuard.await(5, TimeUnit.SECONDS)).isTrue(); }
                    catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new AssertionError(interrupted); }
                }
            };
            var activation = new FutureTask<Void>(() -> { reservation.activate(stops::incrementAndGet); return null; });
            var activate = new Thread(activation, "reservation-activate"); var close = new Thread(reservation::close, "reservation-close");
            try {
                activate.start(); assertThat(inGuard.await(5, TimeUnit.SECONDS)).isTrue(); close.start();
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (close.getState() != Thread.State.BLOCKED && close.isAlive() && System.nanoTime() - until < 0) Thread.onSpinWait();
                assertThat(close.getState()).isEqualTo(Thread.State.BLOCKED); leaveGuard.countDown();
                activation.get(5, TimeUnit.SECONDS); close.join(5000); assertThat(close.isAlive()).isFalse(); assertThat(stops).hasValue(1);
            } finally {
                leaveGuard.countDown(); activate.join(5000); close.join(5000); f.localGuard = () -> {};
                reservedResources.processorsExited(); reservation.releaseAfterKnownTerminal();
            }
        }
    }

    @Test void knownClosedAndPhysicallyReleasedCommandsDoNotConsumeCumulativeCapacity() {
        try (var f = new Fixture(64, 2)) {
            for (int sequence = 1; sequence <= 3; sequence++) {
                var request = f.request("FULL", sequence); var accepted = f.owners.reserve(request);
                assertThat(accepted.outcome()).as("start sequence %s", sequence).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
                var spec = new ValidationRunSpec(f.comparison, ValidationMode.FULL, ValidationMethod.COUNT);
                var identity = new ValidationRunIdentity(accepted.owner(), "task", request.run(), spec.mode(), spec.fingerprint(), 1, "rules");
                var start = new ValidationReportAdmission.Start(f.task, 1, sequence, request.command().toString(), identity);
                var reservation = f.owners.take(start); var resources = reservation.resources(); var access = reservation.access();
                var run = new ValidationControlStore.Run(identity, reservation.countingGeneration(), start, spec);
                assertThat(access.admissions().reserve(start)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
                assertThat(access.control().join(run)).isEqualTo(ValidationControlStore.Join.JOINED);
                access.admissions().open(new ValidationReportAdmission.Open(start, spec)); reservation.activate(() -> {});
                access.control().transition(new ValidationControlStore.Transition(run, ValidationRunState.STARTING, ValidationRunState.STOPPING));
                access.admissions().close(start);
                access.control().transition(new ValidationControlStore.Transition(run, ValidationRunState.STOPPING, ValidationRunState.STOPPED));
                access.control().retire(new ValidationControlStore.Retirement(run, start.report(), ValidationRunState.STOPPED));
                resources.processorsExited(); reservation.releaseAfterKnownTerminal();
                assertThat(f.resources.snapshot().metadataFrames()).isZero(); assertThat(f.resources.snapshot().processors()).isZero();
                assertThat(f.owners.reserve(request).outcome()).isNotEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            }
        }
    }

    @Test void unusedPipelineMetadataDoesNotConsumeCumulativePipelineCapacity() {
        try (var f = new Fixture(2, 128)) {
            for (String pipeline : List.of("flow", "second", "third")) {
                if (!pipeline.equals("flow")) f.configuration.artifacts().create(new PipelineResource(pipeline, null, List.of(SourceRef.spec("input", false)), null, null,
                        new ServeBlock.Inline("serving", FromRef.literal("orders"), List.of(new SyncElement("out", "views", null, null, null)), null, null), null, null));
                assertThat(f.owners.readOwner(pipeline)).isEmpty();
            }
        }
    }

    @Test void aSlowPreparationKeepsTheFullHandoffWindowAfterAcceptance() {
        var now = new AtomicLong(System.nanoTime());
        try (var f = new Fixture(64, 2, now::get)) {
            var request = f.request("FULL", 1);
            f.startup = (saved, spec) -> {
                now.addAndGet(Duration.ofSeconds(31).toNanos());
                f.owners.expire();
                return NativeValidationOwnerReservations.StartupGate.ready();
            };
            assertThat(f.owners.reserve(request).outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            now.addAndGet(Duration.ofSeconds(29).toNanos());
            f.owners.expire();
            assertThat(f.owners.reserve(request).outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            now.addAndGet(Duration.ofSeconds(2).toNanos());
            f.owners.expire();
            assertThat(f.owners.reserve(request).outcome()).isEqualTo(ValidationOwnerRouter.Outcome.REJECTED);
        }
    }

    @Test void expiredAcceptedHandoffCannotResurrectItsOriginalWithoutAConfigTicket() {
        var now = new AtomicLong(System.nanoTime());
        try (var f = new Fixture(64, 2, now::get)) {
            var request = f.request("FULL", 1);
            assertThat(f.owners.reserve(request).outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            now.addAndGet(Duration.ofSeconds(31).toNanos()); f.owners.expire();
            assertThat(f.resources.snapshot().metadataFrames()).isZero(); assertThat(f.resources.snapshot().processors()).isZero();
            assertThat(f.owners.reserve(request).outcome()).isEqualTo(ValidationOwnerRouter.Outcome.REJECTED);
            assertThat(f.tasks.read("flow", "task").orElseThrow().full().permission()).isNull();
            assertThat(f.owners.reserve(f.request("FULL", 1)).outcome()).isEqualTo(ValidationOwnerRouter.Outcome.ACCEPTED);
            assertThat(f.owners.reserve(request).outcome()).isEqualTo(ValidationOwnerRouter.Outcome.REJECTED);
        }
    }

    static final class Fixture implements AutoCloseable {
        final String suffix = UUID.randomUUID().toString().replace("-", ""), configName = "owner_cfg_" + suffix, cacheName = "owner_cache_" + suffix;
        final String processId = "native-owner-test-" + suffix;
        final com.mongodb.client.MongoClient raw = MongoClients.create(MONGO.getReplicaSetUrl());
        final MongoConnectionSettings settings = new MongoConnectionSettings(MONGO.getReplicaSetUrl(configName), null, Duration.ofSeconds(5), processId);
        final MongoConfigurationDomain configuration;
        final StorageBinding.Connection endpoint = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, MONGO.getReplicaSetUrl(cacheName), cacheName, null);
        final MongoCacheDomain cache = MongoCacheDomain.connect(endpoint, Duration.ofSeconds(5), processId);
        final ValidationMemberResources process = new ValidationMemberResources(); final ValidationOwnerTimers timers = new ValidationOwnerTimers();
        final ClusterMembershipGate gate; final HazelcastInstance member; final CacheBusinessScope scope; final WorkloadClaim node;
        final NodeSessionLease nodeLease;
        final ValidationTaskStore tasks; final ValidationReportAdmission.Task task;
        final ValidationTaskSpec comparison; final ValidationMemberResources.Member resources; final NativeValidationOwnerReservations owners;
        final int maxPipelines, maxOperations;
        final LongSupplier handoffClock;
        final Duration ownerTtl;
        volatile Runnable localGuard = () -> {};
        volatile NativeValidationOwnerReservations.Startup startup=(saved,spec)->NativeValidationOwnerReservations.StartupGate.ready();
        Fixture() { this(64, 128); }
        static Fixture withSuccessHandoff(){
            return withSuccessHandoff(StorageBinding.Mode.OP);
        }
        static Fixture withSuccessHandoff(StorageBinding.Mode mode){
            return new Fixture(64,128,System::nanoTime,false,Duration.ofSeconds(30),4,true,mode);
        }
        Fixture(int cooperativeThreads){this(64,128,System::nanoTime,false,Duration.ofSeconds(30),cooperativeThreads);}
        Fixture(Duration ownerTtl){this(64,128,System::nanoTime,false,ownerTtl);}
        Fixture(boolean peers){this(64,128,System::nanoTime,peers);}
        Fixture(int maxPipelines, int maxOperations) { this(maxPipelines, maxOperations, System::nanoTime); }
        Fixture(int maxPipelines, int maxOperations, LongSupplier handoffClock) {this(maxPipelines,maxOperations,handoffClock,false);}
        Fixture(int maxPipelines,int maxOperations,LongSupplier handoffClock,boolean peers){
            this(maxPipelines,maxOperations,handoffClock,peers,Duration.ofSeconds(30));
        }
        Fixture(int maxPipelines,int maxOperations,LongSupplier handoffClock,boolean peers,Duration ownerTtl){
            this(maxPipelines,maxOperations,handoffClock,peers,ownerTtl,4);
        }
        Fixture(int maxPipelines,int maxOperations,LongSupplier handoffClock,boolean peers,Duration ownerTtl,int cooperativeThreads){
            this(maxPipelines,maxOperations,handoffClock,peers,ownerTtl,cooperativeThreads,false,StorageBinding.Mode.OP);
        }
        Fixture(int maxPipelines,int maxOperations,LongSupplier handoffClock,boolean peers,Duration ownerTtl,int cooperativeThreads,boolean handoff,StorageBinding.Mode mode){
            String clusterId=mode==StorageBinding.Mode.CLOUD?"012345678901234567890123":"cluster";
            String installation = mode == StorageBinding.Mode.CLOUD ? "cloud-" + clusterId : "installation";
            if (handoff) {
                var deployment = mode == StorageBinding.Mode.CLOUD
                        ? io.tapstate.core.alerting.AlertChannelPolicy.Deployment.CLOUD_MANAGED
                        : io.tapstate.core.alerting.AlertChannelPolicy.Deployment.ON_PREM;
                var scope = new io.tapstate.core.alerting.AlarmKey.Scope(
                        mode == StorageBinding.Mode.CLOUD ? "111111111111111111111111" : installation, clusterId);
                configuration = MongoConfigurationBootstrap.prepareWithAlerts(settings, clusterId, installation, "setup", 1, scope, deployment);
                raw.getDatabase(configName).getCollection("alert_rules").deleteMany(new org.bson.Document("body.typeId",
                        new org.bson.Document("$in", List.of("validation.failed", "cluster.engine-unavailable"))));
            } else {
                configuration = MongoConfigurationBootstrap.prepare(settings, clusterId, installation, "setup", 1);
            }
            task=new ValidationReportAdmission.Task(clusterId,"flow","task",UUID.randomUUID());
            this.ownerTtl=ownerTtl;
            this.maxPipelines = maxPipelines; this.maxOperations = maxOperations;
            this.handoffClock = handoffClock;
            var binding = configuration.bindings().commitWithFirstCache(new StorageSetupScope(clusterId, installation, "setup", 1), mode, endpoint,
                    new SourceResource(StorageBinding.defaultSourceId(mode), null, "mongodb", Map.of("uri", "mongodb://business.invalid/target"), null, null, null, null));
            scope = binding.preparation().businessScope(); cache.prepareFirstAuth(binding.firstCreation().orElseThrow()); cache.prepareInitialBusiness(binding.preparation(), () -> {});
            if(mode==StorageBinding.Mode.CLOUD)configuration.artifacts().create(
                    new SourceResource("views",null,"mongodb",Map.of("uri","mongodb://business.invalid/target"),null,null,null,null));
            configuration.artifacts().create(new SourceResource("input", null, "mongodb", Map.of("uri", "mongodb://business.invalid/source"), SourceMode.CDC,
                    List.of(TableRef.literal("orders")), null, null));
            configuration.artifacts().create(new PipelineResource("flow", null, List.of(SourceRef.spec("input", false)), null, null,
                    new ServeBlock.Inline("serving", FromRef.literal("orders"), List.of(new SyncElement("out", "views", null, null, null)), null, null), null, null));
            try (var schema = MongoConfigurationDomain.prepareValidationSchema(settings, clusterId, UUID.randomUUID())) { schema.prepareCache(cache); while (!schema.advance(20).ready()) {} }
            if (handoff) {
                configuration.bindings().complete(binding.binding().setup());
                var prepared = MongoConfigurationDomain.prepareValidationAlerts(settings, clusterId, installation, mode, UUID.randomUUID());
                assertThat(prepared.ready()).isTrue();
                configuration.requireValidationHandoffOnAdmission();
            }
            long nodeAskedAt = System.nanoTime();
            node = cache.workloadClaims(scope).acquire(new WorkloadClaimKey(clusterId, WorkloadClaimType.NODE_SESSION, "node"), new WorkloadOwner("node", "boot"), 1, Duration.ofMinutes(5)).claim();
            var config = new Config().setClusterName("native-owner-" + suffix); config.getJetConfig().setEnabled(true).setCooperativeThreadCount(cooperativeThreads);
            config.addExecutorConfig(new com.hazelcast.config.ExecutorConfig(ValidationOwnerRouter.EXECUTOR).setPoolSize(2).setQueueCapacity(16));
            config.getMemberAttributeConfig().setAttribute(ClusterMembershipGate.NODE_ID_ATTRIBUTE, "node").setAttribute(ClusterMembershipGate.BOOT_ID_ATTRIBUTE, "boot");
            config.setProperty("hazelcast.logging.type", "none").setProperty("hazelcast.phone.home.enabled", "false").setProperty("hazelcast.shutdownhook.enabled", "false")
                    .setProperty("hazelcast.operation.thread.count", "2").setProperty("hazelcast.operation.generic.thread.count", "2")
                    .setProperty("hazelcast.io.input.thread.count", "1").setProperty("hazelcast.io.output.thread.count", "1").setProperty("hazelcast.partition.count", "17");
            config.getNetworkConfig().setPort(0).setPortAutoIncrement(false).getInterfaces().setEnabled(true).addInterface("127.0.0.1");
            var join = config.getNetworkConfig().getJoin(); join.getMulticastConfig().setEnabled(false); join.getTcpIpConfig().setEnabled(peers); join.getAutoDetectionConfig().setEnabled(false);
            member = Hazelcast.newHazelcastInstance(config); var properties = new ClusterProperties(); properties.setProfile(ClusterProperties.Profile.PROCESS_FAILURE_ONLY);
            nodeLease = new NodeSessionLease(cache.workloadClaims(scope), node, nodeAskedAt,
                    Duration.ofMinutes(5), Duration.ofMinutes(1), member::shutdown);
            gate = new ClusterMembershipGate(properties); gate.observeNodeSession(nodeLease::active);
            gate.install(new ClusterMembership(clusterId, 1, Set.of("node"))); gate.apply(member.getCluster().getMembers());
            tasks = configuration.validationTasks(() -> {}); var hashes = new TreeMap<String, String>();
            for (String id : List.of("flow", "input", "views")) hashes.put(id, CanonicalHash.of(configuration.artifacts().get(id).orElseThrow()));
            var keys = List.of(new ValidationKeyBinding.Component(List.of("id"), ValidationKey.Kind.EXACT_NUMBER, Set.of("exact-number")));
            comparison = new ValidationTaskSpec("flow", hashes, 1, "rules", List.of(new ValidationTaskSpec.Mapping("mapping", ValidationTaskSpec.OutputKind.SYNC, "out",
                    new ValidationTaskSpec.Table("input", "input", "source", null, "orders", "model", "codec"),
                    new ValidationTaskSpec.Table("out", "views", "target", null, "orders", "model", "codec"), new ValidationTaskSpec.Keys("confirmed", keys, keys))));
            tasks.create(new ValidationTaskStore.Create(task, comparison, ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT, 1000), UUID.randomUUID()));
            resources = process.bind(clusterId, "node", "boot", cooperativeThreads, () -> {}); owners = owner(resources);
        }
        ValidationOwnerRouter.Request request(String mode, long sequence) { return new ValidationOwnerRouter.Request("flow", "task", task.generation(), 1, sequence, mode, UUID.randomUUID(), UUID.randomUUID().toString()); }
        NativeValidationOwnerReservations owner(ValidationMemberResources.Member resources) {
            return owner(resources,null);
        }
        NativeValidationOwnerReservations owner(ValidationMemberResources.Member resources,NativeValidationAlertFacts facts) {
            return new NativeValidationOwnerReservations(member, configuration, cache, scope, () -> WorkloadClaimFence.from(node), gate, resources, process, timers,
                    () -> localGuard.run(), ownerTtl,ownerTtl.compareTo(Duration.ofSeconds(15))>=0?Duration.ofSeconds(5):ownerTtl.dividedBy(3), maxPipelines, maxOperations, handoffClock,new NativeValidationOwnerReservations.Startup(){
                        @Override public NativeValidationOwnerReservations.StartupGate inspect(ValidationSavedDeclarations saved,ValidationRunSpec spec) {
                            return startup.inspect(saved,spec);
                        }
                        @Override public NativeValidationOwnerReservations.StartupGate inspect(ValidationSavedDeclarations saved,ValidationRunSpec spec,
                                ValidationMemberResources.Metadata retained, NativeValidationOwnerReservations.StartupCheck check) {
                            return startup.inspect(saved, spec, retained, check);
                        }
                    },facts);
        }
        @Override public void close() {
            Throwable failure = runCleanup(null, owners::close, resources::close,
                    () -> nodeLease.stopAndClose(member::shutdown), timers::close);
            // Let transaction callbacks finish on their original clients before dropping the databases.
            long deadline = ShutdownAwait.deadline();
            failure = runCleanup(failure,
                    () -> ShutdownAwait.executor(timers.renewals, deadline),
                    () -> ShutdownAwait.executor(timers.deadlines, deadline),
                    process::close, () -> process.awaitStopped(deadline),
                    configuration::close, cache::close, this::endOpenTransactions,
                    () -> raw.getDatabase(configName).drop(), () -> raw.getDatabase(cacheName).drop(), raw::close);
            if (failure instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (failure instanceof Error error) {
                throw error;
            }
        }

        private void endOpenTransactions() {
            try (var maintenance = new MongoConnection(new MongoConnectionSettings(settings.uri(), null, Duration.ofSeconds(5)))) {
                maintenance.verifyConnectivity();
                maintenance.endTransactionsLeftOpenBy(processId, Duration.ofSeconds(5));
            }
        }

        private static Throwable runCleanup(Throwable first, Runnable... actions) {
            for (var action : actions) {
                try {
                    action.run();
                } catch (RuntimeException | Error failure) {
                    if (first == null) {
                        first = failure;
                    } else if (first != failure) {
                        first.addSuppressed(failure);
                    }
                }
            }
            return first;
        }
    }
}
