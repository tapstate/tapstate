package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.engine.validation.ValidationLocalBudget;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import static org.assertj.core.api.Assertions.*;

class ValidationMemberResourcesTest {
    @Test void progressCanAcquireTheFrameReleasedBetweenRefusalAndProbeLookup() throws Exception {
        var clock = java.time.Clock.systemUTC();
        var original = new ValidationOwnerRouter.Request("flow", "task", UUID.randomUUID(), 1, 1, "FULL", UUID.randomUUID(), "run");
        try (var process = new ValidationMemberResources()) {
            var member = process.bind("cluster", "node", "boot", 4, () -> {});
            var pair = member.admitRetainedMetadata(2);
            try (var entry = member.admitMetadata();
                 var probe = member.admitStartupProbe(clock, clock.instant().plusSeconds(4), original, () -> {})) {
                var busy = catchThrowableOfType(TapstateException.class, member::admitMetadata);
                assertThat(busy.args()).containsEntry("limit", "validation.metadataFrames");
                probe.close();
                probe.released().toCompletableFuture().get(2, TimeUnit.SECONDS);
                assertThat(member.snapshot().metadataFrames()).isEqualTo(3);
                assertThatThrownBy(() -> member.progressAfterProbe(original, System.nanoTime() - 1, busy)).isSameAs(busy);
                try (var read = member.progressAfterProbe(original, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(500), busy)) {
                    entry.requireRetained(member);
                    read.requireRetained(member);
                    assertThat(member.snapshot().metadataFrames()).isEqualTo(4);
                }
            } finally { pair.forEach(ValidationMemberResources.Metadata::close); }
            assertThat(member.snapshot().metadataFrames()).isZero();
        }
    }

    @Test void countAdmissionReservesThePeakBeforeOpeningAParentAndItsSequentialLookup() {
        var hash = "a".repeat(64);
        var key = List.of(new ValidationKeyBinding.Component(List.of("id"),ValidationKey.Kind.EXACT_NUMBER,Set.of("exact-number")));
        var source = new ValidationTaskSpec.Table("input","source","db",null,"orders","model","codec");
        var target = new ValidationTaskSpec.Table("sink","target","db",null,"orders","model","codec");
        var child = new ValidationTaskSpec.Table("child","source","db",null,"lines","model","codec");
        var relation = new ValidationOperatorBinding.Relation("line",null,List.of("lines"),ValidationOperatorBinding.Shape.ARRAY,
                child,key,key,key,key,hash,hash);
        var scan = new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.ORDERED_SCAN,key,hash,hash);
        var nativeCount = new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.NATIVE_COUNT,List.of(),hash,hash);
        var nested = new ValidationOperatorBinding.Relation("allocation","line",List.of("lines","allocations"),
                ValidationOperatorBinding.Shape.ARRAY,child,key,key,key,key,hash,hash);
        var sibling = new ValidationOperatorBinding.Relation("return",null,List.of("returns"),
                ValidationOperatorBinding.Shape.ARRAY,child,key,key,key,key,hash,hash);
        var binding = new ValidationOperatorBinding(scan,nativeCount,List.of(),List.of(relation,nested,sibling),List.of());
        var mappings = List.of(new ValidationTaskSpec.Mapping("orders",ValidationTaskSpec.OutputKind.SYNC,"sink",source,target,null,binding));
        var task = new ValidationTaskSpec("flow",Map.of("flow",hash,"source",hash,"target",hash),1,"rules",mappings);
        var spec = new ValidationRunSpec(task,ValidationMode.FULL,ValidationMethod.COUNT);
        var required = NativeValidationOwnerReservations.executionBudget(spec,1);
        assertThat(required.workers()).isEqualTo(15);
        assertThat(required.reads()).isEqualTo(3);
        assertThat(required.connections()).isEqualTo(3);
        try (var process = new ValidationMemberResources()) {
            var member = process.bind("cluster","node","boot",4,()->{});
            int capacity = member.snapshot().data().capacity().workers();
            try (var occupied = member.reserve(new ValidationLocalBudget.Amount(0,capacity-required.workers()+1,0,0),0)) {
                assertThatThrownBy(() -> member.reserve(required,1)).isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ValidationError.VALUE_LIMIT_EXCEEDED));
                assertThat(member.snapshot().processReserved().reads()).isZero();
                assertThat(member.snapshot().processors()).isZero();
            }
            try (var occupied = member.reserve(new ValidationLocalBudget.Amount(0,capacity-required.workers(),0,0),0);
                 var granted = member.reserve(required,1)) {
                assertThat(member.snapshot().processReserved().workers()).isEqualTo(capacity);
            }
            assertThat(member.snapshot().processReserved().isEmpty()).isTrue();
        }
    }

    @Test void aFencedQueuedControlReportsItsFailureWithoutEscapingTheWorker() throws Exception {
        var entered = new CountDownLatch(4);
        var release = new CountDownLatch(1);
        var live = new AtomicBoolean(true);
        var called = new AtomicBoolean();
        var refused = new TapstateException(io.tapstate.spi.store.IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
        var uncaught = new ConcurrentLinkedQueue<Throwable>();
        var threads = new ConcurrentLinkedQueue<Thread>();
        try (var process = new ValidationMemberResources()) {
            var io = (ThreadPoolExecutor) org.springframework.test.util.ReflectionTestUtils.getField(process, "controls");
            var original = io.getThreadFactory();
            io.setThreadFactory(task -> {
                var thread = original.newThread(task);
                thread.setUncaughtExceptionHandler((worker, failure) -> uncaught.add(failure));
                threads.add(thread);
                return thread;
            });
            var member = process.bind("cluster", "node", "boot", 4, () -> { if (!live.get()) throw refused; });
            for (int index = 0; index < 4; index++) io.execute(() -> {
                entered.countDown();
                try { release.await(); }
                catch (InterruptedException interrupted) { throw new AssertionError(interrupted); }
            });
            try {
                assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
                var control = member.admitControl();
                control.execute(() -> called.set(true));
                live.set(false);
                release.countDown();
                assertThatThrownBy(() -> control.released().toCompletableFuture().get(2, TimeUnit.SECONDS))
                        .isInstanceOf(ExecutionException.class).hasCause(refused);
                io.shutdown();
                assertThat(io.awaitTermination(2, TimeUnit.SECONDS)).isTrue();
                // Release completes before an uncaught handler; join every worker before inspecting it.
                for (var thread : threads) {
                    thread.join(2000);
                    assertThat(thread.isAlive()).isFalse();
                }
                assertThat(uncaught).isEmpty();
                assertThat(called).isFalse();
                assertThat(member.snapshot().processReserved().isEmpty()).isTrue();
                assertThat(member.snapshot().metadataFrames()).isZero();
            } finally { release.countDown(); }
        } finally { release.countDown(); }
    }
    @Test @org.junit.jupiter.api.Timeout(10)
    void aSecondProbeForTheSameOperationSharesTheOriginalProgressDeadline() throws Exception {
        var original = new ValidationOwnerRouter.Request("flow", "task", UUID.randomUUID(), 1, 1, "FULL", UUID.randomUUID(), "run");
        var busy = new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED, Map.of("limit", "validation.metadataFrames"), null);
        var clock = java.time.Clock.systemUTC();
        var reader = new java.util.concurrent.atomic.AtomicReference<Thread>();
        var next = new java.util.concurrent.atomic.AtomicReference<Runnable>();
        try (var process = new ValidationMemberResources()) {
            var member = process.bind("cluster", "node", "boot", 4, () -> {
                if (Thread.currentThread() == reader.get()) {
                    var action = next.getAndSet(null);
                    if (action != null) action.run();
                }
            });
            var pair = member.admitRetainedMetadata(2);
            var second = new java.util.concurrent.atomic.AtomicReference<ValidationMemberResources.Probe>();
            try (var entry = member.admitMetadata();
                 var probe = member.admitStartupProbe(clock, clock.instant().plusSeconds(4), original, () -> {})) {
                var read = new FutureTask<>(() -> member.progressAfterProbe(original, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(500), busy));
                var waiter = Thread.ofPlatform().daemon().unstarted(read);
                reader.set(waiter);
                waiter.start();
                try {
                    awaitMetadataWait(waiter);
                    next.set(() -> second.set(member.admitStartupProbe(clock, clock.instant().plusSeconds(4), original, () -> {})));
                    probe.close();
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
                    while (second.get() == null && waiter.isAlive() && System.nanoTime() < deadline) Thread.sleep(1);
                    assertThat(second.get()).isNotNull();
                    awaitMetadataWait(waiter);
                    second.get().close();
                    try (var frame = read.get(2, TimeUnit.SECONDS)) {
                        frame.requireRetained(member);
                        entry.requireRetained(member);
                    }
                } finally {
                    waiter.interrupt();
                    waiter.join(2000);
                    if (second.get() != null) second.get().close();
                }
            } finally { pair.forEach(ValidationMemberResources.Metadata::close); }
            assertThat(member.snapshot().metadataFrames()).isZero();
        }
    }

    @Test @org.junit.jupiter.api.Timeout(10)
    void onlyOneMatchingProgressReadCanWaitForTheProbeToPhysicallyDrain() throws Exception {
        var clock = java.time.Clock.systemUTC();
        var original = new ValidationOwnerRouter.Request("flow", "task", UUID.randomUUID(), 1, 1, "FULL", UUID.randomUUID(), "run");
        var stale = new ValidationOwnerRouter.Request("flow", "task", original.taskGeneration(), 1, 1, "FULL", UUID.randomUUID(), "run");
        var busy = new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED, Map.of("limit", "validation.metadataFrames"), null);
        try (var process = new ValidationMemberResources()) {
            var member = process.bind("cluster", "node", "boot", 4, () -> {});
            var pair = member.admitRetainedMetadata(2);
            var workers = new CompletableFuture<Void>();
            var rows = new CompletableFuture<Void>();
            try (var entry = member.admitMetadata();
                 var probe = member.admitStartupProbe(clock, clock.instant().plusSeconds(4), original, () -> {})) {
                probe.retain(() -> {}, workers, rows);
                assertThatThrownBy(() -> member.progressAfterProbe(stale, System.nanoTime() + TimeUnit.SECONDS.toNanos(20), busy))
                        .isSameAs(busy);
                assertThatThrownBy(() -> member.progressAfterProbe(original, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(20), busy))
                        .isSameAs(busy);
                var result = new FutureTask<>(() -> member.progressAfterProbe(original, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(500), busy));
                var waiter = Thread.ofPlatform().daemon().start(result);
                try {
                    awaitMetadataWait(waiter);
                    assertThatThrownBy(() -> member.progressAfterProbe(original, System.nanoTime() + TimeUnit.SECONDS.toNanos(20), busy))
                            .isSameAs(busy);
                    probe.close();
                    workers.complete(null);
                    assertThat(result.isDone()).isFalse();
                    assertThat(member.snapshot().metadataFrames()).isEqualTo(4);
                    rows.complete(null);
                    try (var response = result.get(2, TimeUnit.SECONDS)) {
                        entry.requireRetained(member);
                        response.requireRetained(member);
                        pair.forEach(lease -> lease.requireRetained(member));
                        assertThat(member.snapshot().metadataFrames()).isEqualTo(4);
                    }
                } finally { workers.complete(null); rows.complete(null); waiter.interrupt(); waiter.join(2000); }
            } finally { pair.forEach(ValidationMemberResources.Metadata::close); }
            assertThat(member.snapshot().metadataFrames()).isZero();
            assertThat(member.snapshot().processReserved().isEmpty()).isTrue();
        }
    }

    @Test @org.junit.jupiter.api.Timeout(12)
    void startupProbeWaitsForOneControlButNeverForAnotherNativeWorker() throws Exception {
        var clock = java.time.Clock.systemUTC();
        for (var action : List.of("release", "cancel", "timeout")) {
            try (var process = new ValidationMemberResources()) {
                var member = process.bind("cluster", "node", "boot", 4, () -> {});
                var pair = member.admitRetainedMetadata(2);
                var cancelled = new AtomicBoolean();
                try (var start = member.admitMetadata(); var progress = member.admitMetadata()) {
                    var deadline = clock.instant().plusMillis(action.equals("timeout") ? 500 : 4000);
                    var request = new ValidationOwnerRouter.Request("flow", "task", UUID.randomUUID(), 1, 1,
                            "FULL", UUID.randomUUID(), "run");
                    var result = new FutureTask<>(() -> member.admitStartupProbe(clock, deadline, request, () -> {
                        if (cancelled.get()) throw new NativeValidationCancellation("node");
                    }));
                    var waiter = Thread.ofPlatform().daemon().start(result);
                    try {
                        awaitMetadataWait(waiter);
                        assertThat(member.snapshot().metadataFrames()).isEqualTo(4);
                        assertThat(member.snapshot().processReserved().workers()).isOne();
                        if (action.equals("release")) {
                            progress.close();
                            try (var probe = result.get(2, TimeUnit.SECONDS)) {
                                probe.require();
                                start.requireRetained(member);
                                pair.forEach(lease -> lease.requireRetained(member));
                                assertThat(member.snapshot().metadataFrames()).isEqualTo(4);
                                assertThatThrownBy(() -> member.admitStartupProbe(clock, clock.instant().plusSeconds(20), request, () -> {}))
                                        .isInstanceOf(TapstateException.class);
                            }
                        } else {
                            if (action.equals("cancel")) { cancelled.set(true); member.wakeMetadataWaiters(); }
                            var failure = catchThrowable(() -> result.get(2, TimeUnit.SECONDS));
                            assertThat(failure).isInstanceOf(ExecutionException.class).hasCauseInstanceOf(TapstateException.class);
                            assertThat(((TapstateException) failure.getCause()).code()).isEqualTo(action.equals("cancel")
                                    ? ValidationError.EXECUTION_CANCELLED : ValidationError.VALUE_LIMIT_EXCEEDED);
                            assertThat(member.snapshot().metadataFrames()).isEqualTo(4);
                        }
                    } finally { waiter.interrupt(); waiter.join(2000); }
                } finally { pair.forEach(ValidationMemberResources.Metadata::close); }
                assertThat(member.snapshot().metadataFrames()).isZero();
                assertThat(member.snapshot().processReserved().isEmpty()).isTrue();
            }
        }
    }

    @Test void retiringTheSavedReaderReturnsItsWorkerAndLeavesTheOtherProbeAlone() throws Exception {
        var budget = new ValidationMetadataBudget();
        var clock = java.time.Clock.systemUTC();
        try (var process = new ValidationMemberResources(budget)) {
            var reader = process.bind("cluster", "node", "boot", 4, () -> {});
            var other = process.bind("cluster", "node", "boot", 4, () -> {});
            try (var maintenance = other.admitMaintenanceMetadata(); var work = other.admitWorkMetadata();
                 var probe = other.admitWorkMetadata()) {
                var result = new FutureTask<>(() -> reader.admitSavedReadMetadata(clock, clock.instant().plusSeconds(10)));
                var waiter = Thread.ofPlatform().daemon().start(result);
                try {
                    awaitMetadataWait(waiter);
                    assertThat(other.snapshot().processReserved().workers()).isOne();
                    reader.close();
                    assertThatThrownBy(() -> result.get(2, TimeUnit.SECONDS)).hasCauseInstanceOf(TapstateException.class);
                    assertThat(other.snapshot().processReserved().isEmpty()).isTrue();
                    assertThat(budget.inUse()).isEqualTo(3);
                    work.requireRetained(other);
                    probe.requireRetained(other);
                } finally { waiter.interrupt(); waiter.join(2000); }
            }
        }
        assertThat(budget.inUse()).isZero();
    }

    @Test void deferredMetadataRetirementAndCancellationReturnTheWaitingWorkerWithoutReturningOtherFrames()throws Exception{
        for(String ending:List.of("member","process","cancel")){
            var budget=new ValidationMetadataBudget();var cancelled=new AtomicBoolean();
            try(var process=new ValidationMemberResources(budget)){
                var member=process.bind("cluster","node","boot",4,()->{});
                try(var first=member.admitMetadata();var second=member.admitMetadata();var third=member.admitMetadata()){
                    var result=new FutureTask<>(()->member.admitRetainedMetadataAfterControls(2,TimeUnit.SECONDS.toNanos(3),()->{},cancelled::get));
                    var waiter=Thread.ofPlatform().daemon().start(result);
                    try{
                        awaitMetadataWait(waiter);assertThat(member.snapshot().processReserved()).isEqualTo(new ValidationLocalBudget.Amount(64L*1024,1,0,0));
                        if(ending.equals("member"))member.close();else if(ending.equals("process"))process.close();else{cancelled.set(true);member.wakeMetadataWaiters();}
                        var failed=catchThrowable(()->result.get(2,TimeUnit.SECONDS));assertThat(failed).isInstanceOf(ExecutionException.class).hasCauseInstanceOf(TapstateException.class);
                        if(ending.equals("cancel"))assertThat(((TapstateException)failed.getCause()).code()).isEqualTo(ValidationError.EXECUTION_CANCELLED);
                        assertThat(member.snapshot().processReserved().isEmpty()).isTrue();assertThat(member.snapshot().metadataFrames()).isEqualTo(3);
                        try(var fourth=budget.acquire(new Object())){assertThat(budget.inUse()).isEqualTo(4);}
                    }finally{waiter.interrupt();waiter.join(2000);}
                }
                assertThat(budget.inUse()).isZero();
            }
        }
    }
    @Test void aFailureAfterDeferredGrantReturnsItsWholeBundleAndWaitingWorker()throws Exception{
        var budget=new ValidationMetadataBudget();var rejectGrant=new AtomicBoolean();var fatal=new AssertionError("original context failed after grant");
        try(var process=new ValidationMemberResources(budget)){
            var member=process.bind("cluster","node","boot",4,()->{if(rejectGrant.get()&&budget.inUse()==4)throw fatal;});
            try(var first=member.admitMetadata();var second=member.admitMetadata();var third=member.admitMetadata()){
                var result=new FutureTask<>(()->member.admitRetainedMetadataAfterControls(2,TimeUnit.SECONDS.toNanos(3),()->{},()->false));
                var waiter=Thread.ofPlatform().daemon().start(result);
                try{
                    awaitMetadataWait(waiter);rejectGrant.set(true);third.close();
                    var failed=catchThrowable(()->result.get(2,TimeUnit.SECONDS));assertThat(failed).isInstanceOf(ExecutionException.class);assertThat(failed.getCause()).isSameAs(fatal);
                    assertThat(member.snapshot().metadataFrames()).isEqualTo(2);assertThat(member.snapshot().processReserved().isEmpty()).isTrue();
                    try(var thirdAgain=budget.acquire(new Object());var fourth=budget.acquire(new Object())){assertThat(budget.inUse()).isEqualTo(4);}
                }finally{waiter.interrupt();waiter.join(2000);}
            }
            assertThat(budget.inUse()).isZero();
        }
    }
    private static void awaitMetadataWait(Thread waiter)throws Exception{
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(2);
        while(waiter.getState()!=Thread.State.TIMED_WAITING&&waiter.isAlive()&&System.nanoTime()-deadline<0)TimeUnit.MILLISECONDS.sleep(1);
        assertThat(waiter.getState()).isEqualTo(Thread.State.TIMED_WAITING);
    }
    @Test void pendingMetadataReferencesReturnExactlyOnceAndNeverResurrectAfterFinalRelease() {
        try(var process=new ValidationMemberResources()) {
            var member=process.bind("cluster","node","boot",4,()->{});
            var original=member.admitRetainedMetadata();var pending=original.retainIfAlive();
            var callbacks=new AtomicInteger();original.whenCompanionReturns(callbacks::incrementAndGet);
            assertThat(member.snapshot().metadataFrames()).isOne();assertThat(original.references()).isEqualTo(2);
            pending.close();pending.close();assertThat(callbacks).hasValue(1);assertThat(original.references()).isEqualTo(1);
            var next=original.retainIfAlive();original.close();
            assertThat(member.snapshot().metadataFrames()).isOne();next.requireRetained(member);
            assertThatThrownBy(()->original.requireRetained(member)).isInstanceOf(TapstateException.class);
            next.close();assertThat(member.snapshot().metadataFrames()).isZero();assertThat(original.retainIfAlive()).isNull();
        }
    }

    @Test void preOwnerControlKeepsBudgetUntilOriginalBodyExitsAcrossContextClosure()throws Exception{
        var entered=new CountDownLatch(1);var release=new CountDownLatch(1);
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{});var control=member.admitControl();
            control.execute(()->{entered.countDown();try{release.await();}catch(InterruptedException interrupted){throw new AssertionError(interrupted);}});
            try{
                assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();control.close();member.close();
                assertThat(member.snapshot().processReserved()).isEqualTo(new ValidationLocalBudget.Amount(4L*1024*1024,1,1,1));
                assertThat(member.snapshot().data().runs()).isZero();assertThat(member.snapshot().processors()).isZero();
                assertThat(member.snapshot().metadataFrames()).isOne();assertThat(control.released().toCompletableFuture()).isNotDone();
                var next=process.bind("cluster","node","boot",4,()->{});
                assertThatThrownBy(control::require).isInstanceOf(TapstateException.class);
                release.countDown();control.released().toCompletableFuture().get(2,TimeUnit.SECONDS);
                assertThat(next.snapshot().processReserved().isEmpty()).isTrue();assertThat(next.snapshot().metadataFrames()).isZero();
            }finally{release.countDown();control.close();}
        }finally{release.countDown();}
    }
    @Test void anUnsubmittedOrPreSubmissionRefusedControlReturnsOnlyItsOwnAllocation()throws Exception{
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{});var unsubmitted=member.admitControl();unsubmitted.close();
            unsubmitted.released().toCompletableFuture().get(2,TimeUnit.SECONDS);
            assertThat(member.snapshot().processReserved().isEmpty()).isTrue();assertThat(member.snapshot().metadataFrames()).isZero();
            var rejected=member.admitControl();process.close();
            assertThatThrownBy(()->rejected.execute(()->{throw new AssertionError("closed process cannot execute");})).isInstanceOf(TapstateException.class);
            rejected.close();assertThat(member.snapshot().processReserved().isEmpty()).isTrue();assertThat(member.snapshot().metadataFrames()).isZero();
        }
    }
    @Test void saturatedControlExecutorProvesNonSubmissionBeforeReturningTheControlBudget()throws Exception{
        var entered=new CountDownLatch(4);var release=new CountDownLatch(1);var called=new AtomicBoolean();
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{});
            var io=(ExecutorService)org.springframework.test.util.ReflectionTestUtils.getField(process,"controls");
            for(int index=0;index<4;index++)io.execute(()->{entered.countDown();try{release.await();}catch(InterruptedException interrupted){throw new AssertionError(interrupted);}});
            try{
                assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();for(int index=0;index<64;index++)io.execute(()->{});
                var control=member.admitControl();assertThatThrownBy(()->control.execute(()->called.set(true))).isInstanceOf(RejectedExecutionException.class);
                assertThatThrownBy(()->control.released().toCompletableFuture().get(2,TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class).hasCauseInstanceOf(RejectedExecutionException.class);
                assertThat(called).isFalse();assertThat(member.snapshot().processReserved().isEmpty()).isTrue();assertThat(member.snapshot().metadataFrames()).isZero();
            }finally{release.countDown();}
        }finally{release.countDown();}
    }
    @Test void queuedControlKeepsItsOwnEnvelopeThroughProcessShutdownUntilItsWrapperActuallyExits()throws Exception{
        var entered=new CountDownLatch(4);var release=new CountDownLatch(1);var called=new AtomicBoolean();
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{});
            var io=(ExecutorService)org.springframework.test.util.ReflectionTestUtils.getField(process,"controls");
            for(int index=0;index<4;index++)io.execute(()->{entered.countDown();try{release.await();}catch(InterruptedException interrupted){throw new AssertionError(interrupted);}});
            try{
                assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();var control=member.admitControl();control.execute(()->called.set(true));
                process.close();control.close();assertThat(control.released().toCompletableFuture()).isNotDone();
                assertThat(member.snapshot().processReserved().isEmpty()).isFalse();assertThat(member.snapshot().metadataFrames()).isOne();
                release.countDown();assertThatThrownBy(()->control.released().toCompletableFuture().get(2,TimeUnit.SECONDS))
                        .isInstanceOf(ExecutionException.class).hasCauseInstanceOf(TapstateException.class);
                assertThat(called).isFalse();assertThat(member.snapshot().processReserved().isEmpty()).isTrue();assertThat(member.snapshot().metadataFrames()).isZero();
            }finally{release.countDown();}
        }finally{release.countDown();}
    }
    @Test void aQueuedControlReturnsItsOriginalRejectionWithoutAnUncaughtWorkerFailure()throws Exception{
        var entered=new CountDownLatch(4);var release=new CountDownLatch(1);var called=new AtomicBoolean();
        var active=new AtomicBoolean(true);var rejected=ThreeLayerStorePort.refused();
        var uncaught=new java.util.concurrent.ConcurrentLinkedQueue<Throwable>();
        var threads=new java.util.concurrent.CopyOnWriteArrayList<Thread>();
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{if(!active.get())throw rejected;});
            var io=(ThreadPoolExecutor)org.springframework.test.util.ReflectionTestUtils.getField(process,"controls");
            io.setThreadFactory(task->{var thread=new Thread(task);thread.setDaemon(true);thread.setUncaughtExceptionHandler((owner,failure)->uncaught.add(failure));threads.add(thread);return thread;});
            for(int index=0;index<4;index++)io.execute(()->{entered.countDown();try{release.await();}catch(InterruptedException interrupted){Thread.currentThread().interrupt();}});
            try{
                assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();
                var control=member.admitControl();control.execute(()->called.set(true));active.set(false);release.countDown();
                assertThatThrownBy(()->control.released().toCompletableFuture().get(2,TimeUnit.SECONDS))
                        .isInstanceOf(ExecutionException.class).hasCause(rejected);
                io.shutdown();assertThat(io.awaitTermination(2,TimeUnit.SECONDS)).isTrue();
                for(var thread:threads){thread.join(2000);assertThat(thread.isAlive()).isFalse();}
                assertThat(uncaught).isEmpty();assertThat(called).isFalse();
                assertThat(member.snapshot().processReserved().isEmpty()).isTrue();assertThat(member.snapshot().metadataFrames()).isZero();
            }finally{release.countDown();}
        }finally{release.countDown();}
    }
    @Test void commandBodyFailuresStillReachBothTheControlResultAndTheWorkerHandler()throws Exception{
        for(Throwable failure:List.of(ThreeLayerStorePort.refused(),new IllegalStateException("control body invariant"),new AssertionError("fatal control body"))){
            var escaped=new CompletableFuture<Throwable>();
            try(var process=new ValidationMemberResources()){
                var member=process.bind("cluster","node","boot",4,()->{});
                var io=(ThreadPoolExecutor)org.springframework.test.util.ReflectionTestUtils.getField(process,"controls");
                io.setThreadFactory(task->{var thread=new Thread(task);thread.setDaemon(true);thread.setUncaughtExceptionHandler((owner,problem)->escaped.complete(problem));return thread;});
                var control=member.admitControl();control.execute(()->{if(failure instanceof Error fatal)throw fatal;throw (RuntimeException)failure;});
                assertThatThrownBy(()->control.released().toCompletableFuture().get(2,TimeUnit.SECONDS))
                        .isInstanceOf(ExecutionException.class).hasCause(failure);
                assertThat(escaped.get(2,TimeUnit.SECONDS)).isSameAs(failure);
                assertThat(member.snapshot().processReserved().isEmpty()).isTrue();assertThat(member.snapshot().metadataFrames()).isZero();
            }
        }
    }
    @Test @org.junit.jupiter.api.Timeout(30) void closingAnActuallyExitedControlCannotEraseItsOriginalFatalFailure()throws Exception{
        var fatal=new AssertionError("original control body failed");
        try(var process=new ValidationMemberResources();var closer=Executors.newSingleThreadExecutor()){
            var member=process.bind("cluster","node","boot",4,()->{});
            for(int attempt=0;attempt<20000;attempt++){
                var control=member.admitControl();var go=new AtomicBoolean();
                control.execute(()->{Thread.currentThread().setUncaughtExceptionHandler((thread,failure)->{});while(!go.get())Thread.onSpinWait();throw fatal;});
                var closed=closer.submit(()->{go.set(true);while(true){
                    synchronized(control){if(Boolean.TRUE.equals(org.springframework.test.util.ReflectionTestUtils.getField(control,"exited"))){control.close();return;}}
                    Thread.onSpinWait();
                }});
                closed.get(2,TimeUnit.SECONDS);
                assertThatThrownBy(()->control.released().toCompletableFuture().get(2,TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class).hasCause(fatal);
            }
        }
    }
    @Test void borrowedControlDoesNotReturnItsOwnersFrameOrBorrowAnotherContextFrame()throws Exception{
        try(var process=new ValidationMemberResources()){
            var original=process.bind("cluster","node","boot",4,()->{});var other=process.bind("cluster","node","boot",4,()->{});
            try(var frame=original.admitMetadata()){
                var control=original.admitControl(frame);control.close();control.released().toCompletableFuture().get(2,TimeUnit.SECONDS);
                assertThat(original.snapshot().metadataFrames()).isOne();assertThat(original.snapshot().processReserved().isEmpty()).isTrue();
                assertThatThrownBy(()->other.admitControl(frame)).isInstanceOf(TapstateException.class).hasMessageContaining("metadataOwner");
                assertThat(original.snapshot().metadataFrames()).isOne();
            }
            assertThat(original.snapshot().metadataFrames()).isZero();
        }
    }
    @Test void aBlockingMetadataConsumerHasAnExplicitThirdWorkerAndNoRunProcessors()throws Exception{
        var entered=new CountDownLatch(3);var release=new CountDownLatch(1);
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{});var probe=member.admitProbeWithConsumer();
            Runnable blocked=()->{entered.countDown();while(release.getCount()!=0)try{release.await();}catch(InterruptedException ignored){/* Actual native bodies may ignore cancellation. */}};
            var query=probe.queryExecutor().submit(blocked);var decode=probe.decodeExecutor().submit(blocked);var consumer=probe.consumerExecutor().submit(blocked);
            try{
                assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();
                assertThat(member.snapshot().processReserved()).isEqualTo(new ValidationLocalBudget.Amount(16L*1024*1024,3,1,1));
                assertThat(member.snapshot().data().runs()).isZero();assertThat(member.snapshot().processors()).isZero();
                assertThatThrownBy(()->probe.consumerExecutor().submit(()->{})).isInstanceOf(TapstateException.class).hasMessageContaining("metadataWorkers");
                probe.close();assertThat(member.snapshot().metadataFrames()).isOne();consumer.cancel(true);
                assertThat(member.snapshot().processReserved().isEmpty()).isFalse();release.countDown();query.get(2,TimeUnit.SECONDS);decode.get(2,TimeUnit.SECONDS);
                probe.released().toCompletableFuture().get(2,TimeUnit.SECONDS);assertThat(member.snapshot().metadataFrames()).isZero();
            }finally{release.countDown();probe.close();}
            try(var count=member.admitProbe()){assertThatThrownBy(count::consumerExecutor).isInstanceOf(TapstateException.class).hasMessageContaining("probeConsumer");}
        }finally{release.countDown();}
    }
    @Test void retainedRunsAndAnUnresolvedProbeStillLeaveAFrameForCancellation()throws Exception{
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{});
            try(var first=member.admitRetainedMetadata();var second=member.admitRetainedMetadata()){
                var probe=member.admitProbe();var workers=new CompletableFuture<Void>();var rows=new CompletableFuture<Void>();
                var closed=new CountDownLatch(1);probe.retain(closed::countDown,workers,rows);
                try{
                    assertThat(member.snapshot().metadataFrames()).isEqualTo(3);
                    assertThatThrownBy(member::admitProbe).isInstanceOf(TapstateException.class);
                    try(var control=member.admitControl()){
                        control.execute(probe::close);control.released().toCompletableFuture().get(2,TimeUnit.SECONDS);
                    }
                    assertThat(closed.await(2,TimeUnit.SECONDS)).isTrue();
                    assertThat(probe.released().toCompletableFuture()).isNotDone();
                }finally{workers.complete(null);rows.complete(null);probe.close();probe.released().toCompletableFuture().get(2,TimeUnit.SECONDS);}
            }
            assertThat(member.snapshot().metadataFrames()).isZero();assertThat(member.snapshot().processReserved().isEmpty()).isTrue();
        }
    }
    @Test void threeCountFramesKeepScalarStopAndForegroundAdmissibleUntilTheirOwnBodiesExit()throws Exception{
        var entered=new CountDownLatch(1);var release=new CountDownLatch(1);
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",8,()->{});var frames=new ArrayList<ValidationMemberResources.Metadata>();var counts=new ArrayList<ValidationMemberResources.Unbound>();
            try{
                for(int index=0;index<3;index++){frames.add(member.admitRetainedMetadata());counts.add(member.reserve(new ValidationLocalBudget.Amount(32L*1024*1024,3,2,2),1));}
                var baseline=member.snapshot().processReserved();var stop=member.admitOriginalStopControl();
                try{
                    stop.execute(()->{entered.countDown();try{assertThat(release.await(5,TimeUnit.SECONDS)).isTrue();}catch(InterruptedException interrupted){Thread.currentThread().interrupt();throw new AssertionError(interrupted);}});
                    assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();assertThat(member.snapshot().metadataFrames()).isEqualTo(3);
                    assertThatThrownBy(member::admitOriginalStopControl).isInstanceOf(TapstateException.class);
                    try(var foreground=member.admitControl()){var done=new CountDownLatch(1);foreground.execute(done::countDown);assertThat(done.await(2,TimeUnit.SECONDS)).isTrue();foreground.released().toCompletableFuture().get(2,TimeUnit.SECONDS);}
                    stop.close();assertThat(stop.released().toCompletableFuture()).isNotDone();assertThat(member.snapshot().metadataFrames()).isEqualTo(3);
                    assertThat(member.snapshot().processReserved().bytes()).isEqualTo(baseline.bytes()+4L*1024*1024);
                }finally{release.countDown();stop.close();stop.released().toCompletableFuture().get(2,TimeUnit.SECONDS);}
                assertThat(member.snapshot().processReserved()).isEqualTo(baseline);
                try(var next=member.admitOriginalStopControl()){next.close();next.released().toCompletableFuture().get(2,TimeUnit.SECONDS);}
            }finally{release.countDown();frames.forEach(ValidationMemberResources.Metadata::close);counts.forEach(ValidationMemberResources.Unbound::close);}
            assertThat(member.snapshot().metadataFrames()).isZero();assertThat(member.snapshot().processReserved().isEmpty()).isTrue();assertThat(member.snapshot().processors()).isZero();
        }finally{release.countDown();}
    }
    @Test void originalStopPermitReturnsBeforeReleaseObserversRun()throws Exception{
        var entered=new CountDownLatch(1);var release=new CountDownLatch(1);
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{});var stop=member.admitOriginalStopControl();
            var observer=stop.released().thenRun(()->{
                try(var next=member.admitOriginalStopControl()){
                    next.close();assertThat(next.released().toCompletableFuture()).isCompleted();
                }
            });
            try{
                stop.execute(()->{entered.countDown();try{assertThat(release.await(5,TimeUnit.SECONDS)).isTrue();}catch(InterruptedException interrupted){Thread.currentThread().interrupt();throw new AssertionError(interrupted);}});
                assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();stop.close();release.countDown();
                observer.toCompletableFuture().get(2,TimeUnit.SECONDS);
                assertThat(member.snapshot().processReserved().isEmpty()).isTrue();
            }finally{release.countDown();stop.close();}
        }finally{release.countDown();}
    }
    @Test void aMinimalWorkerReceiptPreservesFatalDiagnosisPriority()throws Exception{
        var entered=new CountDownLatch(1);var release=new CountDownLatch(1);
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{});var probe=member.admitProbe();
            var workers=new CompletableFuture<Void>();var rows=new CompletableFuture<Void>();var attempts=new java.util.concurrent.atomic.AtomicInteger();
            probe.retain(()->{if(attempts.incrementAndGet()==1)throw new IllegalStateException("earlier metadata cleanup failure");
                entered.countDown();if(!release.await(5,TimeUnit.SECONDS))throw new AssertionError("fatal worker fixture timeout");},workers.minimalCompletionStage(),rows);
            try{
                probe.close();assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();workers.completeExceptionally(new AssertionError("fatal metadata worker"));rows.complete(null);
                assertThat(member.snapshot().metadataFrames()).isOne();release.countDown();
                assertThatThrownBy(()->probe.released().toCompletableFuture().get(2,TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                        .hasRootCauseInstanceOf(AssertionError.class).hasRootCauseMessage("fatal metadata worker");
            }finally{release.countDown();probe.close();}
        }finally{release.countDown();}
    }
    @Test void aSuccessfulEarlyCloseStillRetriesWhileNativeCleanupRemainsUnconfirmed()throws Exception{
        var retryEntered=new CountDownLatch(1);var release=new CountDownLatch(1);
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{});var probe=member.admitProbe();
            var workers=new CompletableFuture<Void>();var nativeCleanup=new CompletableFuture<Void>();
            var attempts=new java.util.concurrent.atomic.AtomicInteger();
            probe.retain(()->{
                if(attempts.incrementAndGet()==1)return;
                retryEntered.countDown();if(!release.await(5,TimeUnit.SECONDS))throw new AssertionError("native retry fixture timeout");
                nativeCleanup.complete(null);
            },workers,nativeCleanup);
            try{
                probe.close();
                workers.completeExceptionally(new TapstateException(ValidationError.READ_FAILED,Map.of("table","metadata"),null));
                assertThat(retryEntered.await(3,TimeUnit.SECONDS)).isTrue();
                assertThat(probe.released().toCompletableFuture()).isNotDone();
                assertThat(member.snapshot().metadataFrames()).isOne();
                assertThat(member.snapshot().processReserved().isEmpty()).isFalse();
                release.countDown();
                assertThatThrownBy(()->probe.released().toCompletableFuture().get(2,TimeUnit.SECONDS))
                        .isInstanceOf(ExecutionException.class).hasCauseInstanceOf(TapstateException.class);
                assertThat(attempts).hasValue(2);
                assertThat(member.snapshot().metadataFrames()).isZero();
                assertThat(member.snapshot().processReserved().isEmpty()).isTrue();
            }finally{release.countDown();nativeCleanup.complete(null);probe.close();}
        }finally{release.countDown();}
    }
    @Test void processShutdownKeepsOriginalProbeCleanupAliveUntilPhysicalDrain()throws Exception{
        var entered=new CountDownLatch(4);var release=new CountDownLatch(1);
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{});var probe=member.admitProbe();
            var workers=new CompletableFuture<Void>();var rows=new CompletableFuture<Void>();var closed=new CountDownLatch(1);
            probe.retain(()->{closed.countDown();workers.complete(null);rows.complete(null);},workers,rows);
            Runnable blocked=()->{entered.countDown();try{if(!release.await(5,TimeUnit.SECONDS))throw new AssertionError("shutdown cleanup saturation timeout");}catch(InterruptedException e){throw new AssertionError(e);}};
            for(int index=0;index<36;index++)process.cleanup(blocked);
            try{
                assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();process.close();
                assertThat(member.snapshot().metadataFrames()).isOne();assertThat(closed.getCount()).isOne();release.countDown();
                assertThat(closed.await(2,TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(()->probe.released().toCompletableFuture().get(2,TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                        .hasRootCauseInstanceOf(RejectedExecutionException.class);
                assertThat(member.snapshot().processReserved().isEmpty()).isTrue();assertThat(member.snapshot().metadataFrames()).isZero();
                assertThatThrownBy(member::admitProbe).isInstanceOf(TapstateException.class);
            }finally{release.countDown();}
        }finally{release.countDown();}
    }
    @Test void cleanupFailureCannotPublishASuccessfulReleaseReceipt()throws Exception{
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{});var probe=member.admitProbe();
            var workers=new CompletableFuture<Void>();var rows=new CompletableFuture<Void>();
            probe.retain(()->{workers.complete(null);rows.complete(null);throw new IllegalStateException("native close failed after receipts");},workers,rows);
            probe.close();
            assertThatThrownBy(()->probe.released().toCompletableFuture().get(2,TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                    .hasRootCauseMessage("native close failed after receipts");
            assertThat(member.snapshot().processReserved().isEmpty()).isTrue();assertThat(member.snapshot().metadataFrames()).isZero();
        }
    }
    @Test void aCleanupRetryNeedsItsOwnPhysicalExitReceipt()throws Exception{
        var entered=new CountDownLatch(1);var release=new CountDownLatch(1);
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{});var probe=member.admitProbe();
            var workers=new CompletableFuture<Void>();var rows=new CompletableFuture<Void>();var attempts=new java.util.concurrent.atomic.AtomicInteger();
            probe.retain(()->{
                if(attempts.incrementAndGet()==1)throw new IllegalStateException("first metadata close failed");
                entered.countDown();if(!release.await(5,TimeUnit.SECONDS))throw new AssertionError("cleanup retry timeout");
            },workers,rows);
            try{
                probe.close();assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();workers.complete(null);rows.complete(null);
                assertThat(member.snapshot().processReserved().isEmpty()).isFalse();assertThat(member.snapshot().metadataFrames()).isOne();
                release.countDown();assertThatThrownBy(()->probe.released().toCompletableFuture().get(2,TimeUnit.SECONDS))
                        .isInstanceOf(ExecutionException.class).hasRootCauseMessage("first metadata close failed");
                assertThat(member.snapshot().processReserved().isEmpty()).isTrue();assertThat(member.snapshot().metadataFrames()).isZero();
            }finally{release.countDown();probe.close();}
        }finally{release.countDown();}
    }
    @Test void failedMetadataWorkerReceiptStillProvesPhysicalExit()throws Exception{
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{});var probe=member.admitProbe();
            var workers=new CompletableFuture<Void>();var rows=new CompletableFuture<Void>();var closed=new CountDownLatch(1);
            probe.retain(closed::countDown,workers,rows);probe.close();assertThat(closed.await(2,TimeUnit.SECONDS)).isTrue();
            workers.completeExceptionally(new IllegalStateException("metadata query failed after worker exit"));
            assertThat(member.snapshot().processReserved().isEmpty()).isFalse();rows.complete(null);
            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(2)).until(()->member.snapshot().processReserved().isEmpty()&&member.snapshot().metadataFrames()==0);
            assertThat(member.snapshot().metadataFrames()).isZero();assertThat(workers.isCompletedExceptionally()).isTrue();
            assertThatThrownBy(()->probe.released().toCompletableFuture().get(2,TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                    .hasRootCauseMessage("metadata query failed after worker exit");
        }
    }
    @Test void rejectedMetadataCleanupRetriesTheOriginalAfterCapacityReturns()throws Exception{
        var entered=new CountDownLatch(4);var release=new CountDownLatch(1);
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{});var probe=member.admitProbe();
            var workers=new CompletableFuture<Void>();var rows=new CompletableFuture<Void>();var closed=new CountDownLatch(1);
            probe.retain(()->{closed.countDown();workers.complete(null);rows.complete(null);},workers,rows);
            Runnable blocked=()->{entered.countDown();try{if(!release.await(5,TimeUnit.SECONDS))throw new AssertionError("cleanup saturation timeout");}catch(InterruptedException e){throw new AssertionError(e);}};
            for(int index=0;index<36;index++)process.cleanup(blocked);
            try{
                assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();probe.close();
                assertThat(member.snapshot().metadataFrames()).isOne();assertThat(closed.getCount()).isOne();
                release.countDown();assertThat(closed.await(2,TimeUnit.SECONDS)).isTrue();
                org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(2)).until(()->member.snapshot().processReserved().isEmpty()&&member.snapshot().metadataFrames()==0);
                assertThat(member.snapshot().metadataFrames()).isZero();
                assertThatThrownBy(()->probe.released().toCompletableFuture().get(2,TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                        .hasRootCauseInstanceOf(RejectedExecutionException.class);
            }finally{release.countDown();probe.close();}
        }finally{release.countDown();}
    }
    @Test void metadataProbeNeedsNoRunAndKeepsWorkerReceiptsAndBlockedCleanupCharged()throws Exception{
        var work=new CountDownLatch(1);var workRelease=new CountDownLatch(1);var cleanup=new CountDownLatch(1);var cleanupRelease=new CountDownLatch(1);
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{});var probe=member.admitProbe();
            var workers=new CompletableFuture<Void>();var rows=new CompletableFuture<Void>();
            probe.retain(()->{cleanup.countDown();if(!cleanupRelease.await(5,TimeUnit.SECONDS))throw new AssertionError("metadata close timeout");},workers,rows);
            var actual=probe.queryExecutor().submit(()->{work.countDown();if(!workRelease.await(5,TimeUnit.SECONDS))throw new AssertionError("metadata query timeout");return null;});
            try{
                assertThat(work.await(2,TimeUnit.SECONDS)).isTrue();assertThat(member.snapshot().data().runs()).isZero();assertThat(member.snapshot().processors()).isZero();
                assertThat(member.snapshot().processReserved()).isEqualTo(new ValidationLocalBudget.Amount(16L*1024*1024,2,1,1));assertThat(member.snapshot().metadataFrames()).isOne();
                probe.close();assertThat(cleanup.await(2,TimeUnit.SECONDS)).isTrue();workers.complete(null);rows.complete(null);
                assertThat(member.snapshot().processReserved().isEmpty()).isFalse();workRelease.countDown();actual.get(2,TimeUnit.SECONDS);
                assertThat(member.snapshot().processReserved().isEmpty()).isFalse();assertThat(member.snapshot().metadataFrames()).isOne();
                cleanupRelease.countDown();org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(2)).until(()->member.snapshot().processReserved().isEmpty()&&member.snapshot().metadataFrames()==0);
                assertThat(member.snapshot().metadataFrames()).isZero();assertThatThrownBy(probe::queryExecutor).isInstanceOf(TapstateException.class);
            }finally{workRelease.countDown();cleanupRelease.countDown();probe.close();}
        }finally{workRelease.countDown();cleanupRelease.countDown();}
    }
    @Test void cancellingMetadataFuturesDoesNotReleaseAnIgnoringNativeBodyOrPermitAThirdWorker()throws Exception{
        var entered=new CountDownLatch(2);var release=new CountDownLatch(1);
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{});var probe=member.admitProbe();
            Runnable blocked=()->{entered.countDown();while(release.getCount()!=0)try{release.await();}catch(InterruptedException ignored){/* Native calls can ignore an interruption. */}};
            var first=probe.queryExecutor().submit(blocked);var second=probe.decodeExecutor().submit(blocked);
            try{
                assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(()->probe.queryExecutor().submit(()->{})).isInstanceOf(TapstateException.class).hasMessageContaining("metadataWorkers");
                assertThat(first.cancel(true)).isTrue();assertThat(first.isDone()).isTrue();probe.close();
                assertThat(member.snapshot().processReserved().isEmpty()).isFalse();assertThat(member.snapshot().metadataFrames()).isOne();
                release.countDown();second.get(2,TimeUnit.SECONDS);
                org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(2)).until(()->member.snapshot().processReserved().isEmpty()&&member.snapshot().metadataFrames()==0);assertThat(member.snapshot().metadataFrames()).isZero();
            }finally{release.countDown();probe.close();}
        }finally{release.countDown();}
    }
    @Test void replacingAMemberCannotReturnItsOldMetadataReadOrDropARejectedLifetime()throws Exception{
        try(var process=new ValidationMemberResources()){
            var old=process.bind("cluster","node","boot",4,()->{});var probe=old.admitProbe();var nativeExit=new CompletableFuture<Void>();var rowExit=new CompletableFuture<Void>();var closed=new CountDownLatch(1);
            probe.retain(closed::countDown,nativeExit,rowExit);old.close();
            var fresh=process.bind("cluster","node","boot",4,()->{});var next=fresh.admitProbe();
            assertThat(fresh.snapshot().data().runs()).isZero();assertThat(fresh.snapshot().processReserved().bytes()).isEqualTo(32L*1024*1024);assertThat(fresh.snapshot().metadataFrames()).isEqualTo(2);
            assertThatThrownBy(probe::queryExecutor).isInstanceOf(TapstateException.class);probe.close();assertThat(closed.await(2,TimeUnit.SECONDS)).isTrue();
            nativeExit.complete(null);assertThat(fresh.snapshot().processReserved().bytes()).isEqualTo(32L*1024*1024);
            rowExit.complete(null);org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(2)).until(()->fresh.snapshot().processReserved().bytes()==16L*1024*1024&&fresh.snapshot().metadataFrames()==1);
            next.close();assertThat(fresh.snapshot().processReserved().isEmpty()).isTrue();assertThat(fresh.snapshot().metadataFrames()).isZero();
        }
    }
    @Test void closeAfterPreparationRollsBackTheProcessChargeWhenMemberCommitRefuses()throws Exception{
        var entered=new CountDownLatch(1);var leave=new CountDownLatch(1);var done=new CountDownLatch(1);
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{});var control=new ValidationLocalBudget.Amount(65536,1,0,0);
            var run=member.admit(identity("growth-rollback"),control,0,()->{if(Thread.currentThread().getName().equals("rollback-growth")){entered.countDown();try{leave.await();}catch(InterruptedException interrupted){throw new AssertionError(interrupted);}}});
            var held=run.budget().reserve(new ValidationLocalBudget.Amount(0,1,0,0));var failure=new java.util.concurrent.atomic.AtomicReference<Throwable>();
            var growth=new Thread(()->{try{run.growTo(amount(64L*1024*1024,8),1);}catch(Throwable rejected){failure.set(rejected);}finally{done.countDown();}},"rollback-growth");growth.start();
            try{
                assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();
                synchronized(process){leave.countDown();long until=System.nanoTime()+TimeUnit.SECONDS.toNanos(2);while(growth.getState()!=Thread.State.BLOCKED&&System.nanoTime()-until<0)Thread.onSpinWait();
                    assertThat(growth.getState()).isEqualTo(Thread.State.BLOCKED);run.close();}
                assertThat(done.await(2,TimeUnit.SECONDS)).isTrue();assertThat(failure.get()).isInstanceOf(TapstateException.class);
                assertThat(member.snapshot().processReserved()).isEqualTo(control);assertThat(run.budget().envelope()).isEqualTo(control);assertThat(member.snapshot().processors()).isZero();
            }finally{leave.countDown();growth.join(3000);held.close();run.processorsExited();run.close();}
            assertThat(member.snapshot().processReserved().isEmpty()).isTrue();
        }finally{leave.countDown();}
    }
    @Test void aBlockedGrowthGuardCannotHoldProcessorOrDataCleanup()throws Exception{
        var entered=new CountDownLatch(1);var leave=new CountDownLatch(1);
        try(var process=new ValidationMemberResources();var workers=Executors.newFixedThreadPool(2)){
            var member=process.bind("cluster","node","boot",4,()->{});
            var run=member.admit(identity("guard-cleanup"),new ValidationLocalBudget.Amount(65536,1,0,0),0,()->{
                if(Thread.currentThread().getName().equals("blocked-budget-growth")){entered.countDown();try{if(!leave.await(4,TimeUnit.SECONDS))throw new AssertionError("growth guard fixture timeout");}catch(InterruptedException interrupted){throw new AssertionError(interrupted);}}
            });
            var growth=workers.submit(()->{Thread.currentThread().setName("blocked-budget-growth");run.growTo(amount(64L*1024*1024,8),1);});
            assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();var cleanup=workers.submit(()->{run.processorsExited();run.close();});
            try{assertThatCode(()->cleanup.get(500,TimeUnit.MILLISECONDS)).doesNotThrowAnyException();assertThat(member.snapshot().processReserved().isEmpty()).isTrue();}
            finally{leave.countDown();cleanup.get(3,TimeUnit.SECONDS);try{growth.get(3,TimeUnit.SECONDS);}catch(ExecutionException expectedClosed){assertThat(expectedClosed.getCause()).isInstanceOf(TapstateException.class);}}
        }finally{leave.countDown();}
    }
    @Test void aControlOnlyRunGrowsOnTheSameIdentityAndKeepsItsRealReadCharged()throws Exception{
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",8,()->{});
            var control=new ValidationLocalBudget.Amount(65536,1,0,0);var data=amount(64L*1024*1024,8);
            var run=member.admit(identity("waiting"),control,0,()->{});
            assertThat(member.snapshot().processors()).isZero();assertThat(member.snapshot().processReserved().connections()).isZero();
            run.growTo(data,2);run.growTo(data,2);
            assertThat(member.snapshot().processReserved()).isEqualTo(data);assertThat(run.budget().envelope()).isEqualTo(data);assertThat(member.snapshot().processors()).isEqualTo(2);
            var reader=run.budget().reserve(new ValidationLocalBudget.Amount(1024,0,1,1));run.close();run.processorsExited();
            assertThat(member.snapshot().processReserved()).isEqualTo(data);assertThat(member.snapshot().processors()).isZero();
            assertThatThrownBy(()->run.growTo(data,2)).isInstanceOf(TapstateException.class);
            reader.close();run.allReleased().toCompletableFuture().get(2,TimeUnit.SECONDS);assertThat(member.snapshot().processReserved().isEmpty()).isTrue();
        }
    }
    @Test void aFailedControlUpgradeDoesNotLoseEitherLayerOrItsOriginalOwner(){
        try(var process=new ValidationMemberResources()){
            var member=process.bind("cluster","node","boot",4,()->{});var live=new AtomicBoolean(true);
            var control=new ValidationLocalBudget.Amount(65536,1,0,0);var run=member.admit(identity("upgrade-refused"),control,0,()->{if(!live.get())throw new TapstateException(ValidationError.OWNER_NOT_AUTHORIZED,Map.of("pipeline","flow"),null);});
            var before=member.snapshot();
            assertThatThrownBy(()->run.growTo(amount(64L*1024*1024,8),3)).isInstanceOf(TapstateException.class);
            assertThat(member.snapshot()).isEqualTo(before);live.set(false);
            assertThatThrownBy(()->run.growTo(amount(64L*1024*1024,8),1)).isInstanceOf(TapstateException.class);
            assertThat(member.snapshot()).isEqualTo(before);assertThat(run.budget().envelope()).isEqualTo(control);
            run.close();run.processorsExited();assertThat(member.snapshot().processReserved().isEmpty()).isTrue();
        }
    }
    @Test void aReleaseCallbackCannotHoldTheRunMonitorAndBlockItsOtherCleanup() throws Exception {
        var callback = new CountDownLatch(1); var release = new CountDownLatch(1);
        try (var process = new ValidationMemberResources(); var workers = Executors.newFixedThreadPool(2)) {
            var member = process.bind("cluster", "node", "boot", 4, () -> {});
            var run = member.admit(identity("release-callback"), amount(1024 * 1024, 1), 1, () -> {}); run.close();
            run.allReleased().thenRun(() -> {
                callback.countDown(); try { if (!release.await(5, TimeUnit.SECONDS)) throw new AssertionError("release callback timeout"); }
                catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new AssertionError(interrupted); }
            });
            var exiting = workers.submit(run::processorsExited);
            try {
                assertThat(callback.await(3, TimeUnit.SECONDS)).isTrue();
                var closing = workers.submit(run::close);
                assertThatCode(() -> closing.get(500, TimeUnit.MILLISECONDS)).doesNotThrowAnyException();
            } finally { release.countDown(); exiting.get(3, TimeUnit.SECONDS); }
        } finally { release.countDown(); }
    }
    @Test void anOwnerGuardErrorBeforeBindingReturnsTheUnusedEnvelopeAndProcessorSlot() {
        try (var process = new ValidationMemberResources()) {
            var member = process.bind("cluster", "node", "boot", 4, () -> {}); var fatal = new AssertionError("owner guard failed");
            assertThatThrownBy(() -> member.admit(identity("failed"), amount(64L * 1024 * 1024, 8), 1, () -> { throw fatal; })).isSameAs(fatal);
            assertThat(member.snapshot().processReserved().isEmpty()).isTrue(); assertThat(member.snapshot().processors()).isZero();
            assertThat(member.snapshot().data().runs()).isZero();
            var admitted = member.admit(identity("next"), amount(64L * 1024 * 1024, 8), 1, () -> {}); admitted.close(); admitted.processorsExited();
        }
    }
    @Test void localEnvelopePrecedesTheDurableOwnerAndBindsOnlyOnce() throws Exception {
        try (var process = new ValidationMemberResources()) {
            var member = process.bind("cluster", "node", "boot", 8, () -> {});
            var reserved = member.reserve(amount(64L * 1024 * 1024, 8), 1);
            assertThat(member.snapshot().data().runs()).isZero(); assertThat(member.snapshot().processReserved().bytes()).isEqualTo(64L * 1024 * 1024);
            var run = reserved.bind(identity("bound"), () -> {}); reserved.close();
            assertThat(member.snapshot().data().runs()).isOne();
            assertThatThrownBy(() -> reserved.bind(identity("other"), () -> {})).isInstanceOf(TapstateException.class);
            run.close(); run.processorsExited(); run.released().toCompletableFuture().get(2, TimeUnit.SECONDS);
            var cancelled = member.reserve(amount(64L * 1024 * 1024, 8), 1); cancelled.close();
            assertThatThrownBy(() -> cancelled.bind(identity("late"), () -> {})).isInstanceOf(TapstateException.class);
            assertThat(member.snapshot().processors()).isZero(); assertThat(member.snapshot().processReserved().isEmpty()).isTrue();
        }
    }
    @Test void replacingAContextNeverReturnsItsRetainedDataOrMetadataReservations() throws Exception {
        try (var process = new ValidationMemberResources()) {
            var original = process.bind("cluster", "node", "boot", 8, () -> {}); var metadata = original.admitMetadata();
            var old = original.admit(identity("old"), amount(64L * 1024 * 1024, 8), 1, () -> {});
            var nativeRead = old.budget().reserve(new ValidationLocalBudget.Amount(1024, 0, 1, 1));
            var request = new ValidationOwnerRouter.Request("pipeline", "task", java.util.UUID.randomUUID(),
                    1, 1, "FULL", java.util.UUID.randomUUID(), "old");
            var status = ValidationOwnerRouter.Command.of(ValidationOwnerRouter.Action.STATUS, request, identity("old").owner());
            original.close(); old.close(); old.processorsExited();
            assertThat(process.hasOutstandingRun(status)).isTrue();
            assertThat(old.released().toCompletableFuture()).isNotDone();
            var next = process.bind("cluster", "node", "boot", 8, () -> {});
            assertThat(next.snapshot().processReserved().bytes()).isEqualTo(64L * 1024 * 1024); assertThat(next.snapshot().metadataFrames()).isOne();
            var fresh = next.admit(identity("new"), amount(64L * 1024 * 1024, 8), 1, () -> {});
            assertThat(next.snapshot().processReserved().bytes()).isEqualTo(128L * 1024 * 1024);
            nativeRead.close(); old.released().toCompletableFuture().get(2, TimeUnit.SECONDS); metadata.close();
            assertThat(process.hasOutstandingRun(status)).isFalse();
            assertThat(next.snapshot().processReserved().bytes()).isEqualTo(64L * 1024 * 1024); assertThat(next.snapshot().metadataFrames()).isZero();
            fresh.close(); fresh.released().toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertThat(next.snapshot().processors()).isOne(); fresh.processorsExited();
            assertThat(next.snapshot().processors()).isZero(); assertThat(next.snapshot().processReserved().isEmpty()).isTrue();
        }
    }

    @Test void cancellingAQueuedFutureCannotFreeItsWrapperOrAnExecutingBody() throws Exception {
        var release = new CountDownLatch(1);
        try (var process = new ValidationMemberResources()) {
            var member = process.bind("cluster", "node", "boot", 8, () -> {});
            var run = member.admit(identity("workers"), amount(4L * 1024 * 1024, 32), 1, () -> {});
            var executor = run.queryExecutor(); var entered = new CountDownLatch(16); var futures = new ArrayList<Future<?>>();
            try {
                for (int index = 0; index < 16; index++) futures.add(executor.submit(() -> {
                    entered.countDown(); if (!release.await(10, TimeUnit.SECONDS)) throw new AssertionError("worker gate timed out"); return null;
                }));
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue(); var ran = new AtomicBoolean();
                var queued = executor.submit(() -> ran.set(true)); assertThat(queued.cancel(true)).isTrue();
                var cleanup = new AtomicBoolean(); process.cleanup(() -> cleanup.set(true)).toCompletableFuture().get(2, TimeUnit.SECONDS);
                assertThat(cleanup).isTrue(); run.close(); run.processorsExited();
                assertThat(run.released().toCompletableFuture()).isNotDone(); assertThat(run.budget().used().workers()).isEqualTo(17);
                assertThat(member.snapshot().processReserved().bytes()).isEqualTo(4L * 1024 * 1024);
                release.countDown(); for (var future : futures) future.get(5, TimeUnit.SECONDS);
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue(); run.released().toCompletableFuture().get(2, TimeUnit.SECONDS);
                assertThat(ran).isFalse(); assertThat(member.snapshot().processReserved().isEmpty()).isTrue();
            } finally { release.countDown(); run.close(); run.processorsExited(); }
        } finally { release.countDown(); }
    }

    @Test void metadataAndProcessorLimitsDoNotResetWhenAMemberHandleCloses() {
        try (var process = new ValidationMemberResources()) {
            var old = process.bind("cluster", "node", "boot", 4, () -> {});
            var frames = new ArrayList<ValidationMemberResources.Metadata>(); for (int index = 0; index < 4; index++) frames.add(old.admitMetadata());
            old.close(); var current = process.bind("cluster", "node", "boot", 4, () -> {});
            assertThatThrownBy(current::admitMetadata).isInstanceOf(TapstateException.class).hasMessageContaining("metadataFrames");
            frames.removeFirst().close(); try (var reclaimed = current.admitMetadata()) { assertThat(reclaimed.reservedBytes()).isEqualTo(64L * 1024 * 1024); }
            frames.forEach(ValidationMemberResources.Metadata::close);
            var one = current.admit(identity("one"), amount(1024 * 1024, 1), 1, () -> {});
            var two = current.admit(identity("two"), amount(1024 * 1024, 1), 1, () -> {});
            assertThatThrownBy(() -> current.admit(identity("three"), amount(1024 * 1024, 1), 1, () -> {}))
                    .isInstanceOf(TapstateException.class).hasMessageContaining("cooperativeHeadroom");
            one.close(); assertThatThrownBy(() -> current.admit(identity("three"), amount(1024 * 1024, 1), 1, () -> {})).isInstanceOf(TapstateException.class);
            one.processorsExited(); var three = current.admit(identity("three"), amount(1024 * 1024, 1), 1, () -> {});
            two.close(); two.processorsExited(); three.close(); three.processorsExited();
            assertThat(current.snapshot().processors()).isZero();
        }
    }

    @Test void changingNodeOrBootCannotCreateAnotherProcessBudget() throws Exception {
        try (var process = new ValidationMemberResources()) {
            var first = process.bind("cluster", "node", "boot", 8, () -> {});
            var old = first.admit(identity("old-budget"), amount(192L * 1024 * 1024, 8), 1, () -> {});
            var other = process.bind("cluster", "other", "other-boot", 8, () -> {});
            var identity = new ValidationRunIdentity(new ValidationOwner("cluster", "pipeline", "other", "other-boot", 1, 1, 1), "task", "new-budget", ValidationMode.FULL, "spec", 1, "rules");
            assertThatThrownBy(() -> other.admit(identity, amount(128L * 1024 * 1024, 8), 1, () -> {}))
                    .isInstanceOf(TapstateException.class).hasMessageContaining("processEnvelope");
            old.close(); old.processorsExited(); old.released().toCompletableFuture().get(2, TimeUnit.SECONDS);
            var admitted = other.admit(identity, amount(128L * 1024 * 1024, 8), 1, () -> {}); admitted.close(); admitted.processorsExited();
        }
    }

    private static ValidationLocalBudget.Amount amount(long bytes, int workers) { return new ValidationLocalBudget.Amount(bytes, workers, 4, 4); }
    private static ValidationRunIdentity identity(String run) {
        return new ValidationRunIdentity(new ValidationOwner("cluster", "pipeline", "node", "boot", 1, 1, 1), "task", run, ValidationMode.FULL, "spec", 1, "rules");
    }
}
