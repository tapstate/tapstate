package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.function.SupplierEx;
import io.tapstate.adapters.pdk.ConnectorError;
import io.tapstate.core.common.FailureFact;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.runtime.engine.EngineError;
import io.tapstate.runtime.engine.PreparesTargets;
import io.tapstate.runtime.engine.SinkAck;
import io.tapstate.runtime.engine.SinkAckFactory;
import io.tapstate.runtime.engine.nest.NestError;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.WriteResult;
import io.tapstate.spi.sink.internal.NestDeleteWriter;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.ClusterMembership;
import io.tapstate.spi.store.DeadlineWorkloadClaimStore;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaim;
import io.tapstate.spi.store.WorkloadClaimAttempt;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimReading;
import io.tapstate.spi.store.WorkloadClaimStore;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

/**
 * What a member is allowed to send outside the cluster on a run's behalf, answered from that member's own
 * reading of the run's generations rather than from a store round trip per batch.
 */
class ExecutionAuthorizationTest {

    private static final Duration TTL = Duration.ofSeconds(30);
    private static final Duration RENEW = Duration.ofSeconds(10);
    private static final Duration WINDOW = Duration.ofSeconds(10);
    private static final WorkloadOwner NODE_A = new WorkloadOwner("node-a", "boot-a");
    private static final WorkloadOwner NODE_B = new WorkloadOwner("node-b", "boot-b");

    private final InMemoryWorkloadClaimStore claims = new InMemoryWorkloadClaimStore();
    private final ClusterMembershipGate membership = eligibleGate();
    private final AtomicLong nanos = new AtomicLong();

    @Test void aColdLifecycleReaderNeverWaitsForTheClaimStore() throws Exception {
        submittedRun();
        var key = new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders");
        var reading = claims.read(key).orElseThrow();
        var scope = new PipelineIntentScope("cluster-a", 1, "cache", "orders", 1);
        var fence = new ExecutionFence(scope, WorkloadClaimFence.from(reading.claim()));
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var store = mock(WorkloadClaimStore.class);
        when(store.readPipeline(scope)).thenAnswer(call -> {
            assertThat(Thread.currentThread().getName()).isEqualTo("tapstate-scoped-proof-read");
            entered.countDown();
            assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            return Optional.of(reading);
        });
        try (var guard = ExecutionAuthorization.scoped(new CacheBusinessScope("cluster-a", 1, "cache"),
                store, WINDOW, nanos::get, () -> true); var caller = Executors.newSingleThreadExecutor()) {
            try {
                var response = caller.submit(() -> guard.observedAuthorization(fence));
                assertThat(entered.await(1, TimeUnit.SECONDS)).isTrue();
                assertThat(response.get(250, TimeUnit.MILLISECONDS)).isFalse();
            } finally { release.countDown(); }
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(2))
                    .until(() -> guard.observedAuthorization(fence));
            nanos.addAndGet(WINDOW.toNanos() + 1);
            org.mockito.Mockito.doThrow(new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "offline"), null))
                    .when(store).readPipeline(scope);
            org.junit.jupiter.api.Assertions.assertTimeout(Duration.ofMillis(250), () ->
                    assertThat(guard.observedAuthorization(fence)).isFalse());
        }
    }

    @Test void repeatedDisplayPollsRespectTheRefreshIntervalAfterAnAbsentClaim() {
        submittedRun();
        var reading = claims.read(new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders")).orElseThrow();
        var scope = new PipelineIntentScope("cluster-a", 1, "cache", "orders", 1);
        var fence = new ExecutionFence(scope, WorkloadClaimFence.from(reading.claim()));
        var reads = new AtomicInteger();
        var store = mock(WorkloadClaimStore.class);
        when(store.readPipeline(scope)).thenAnswer(call -> { reads.incrementAndGet(); return Optional.empty(); });
        try (var guard = ExecutionAuthorization.scoped(new CacheBusinessScope("cluster-a", 1, "cache"),
                store, Duration.ofMinutes(1), nanos::get, () -> true)) {
            assertThat(guard.observedAuthorization(fence)).isFalse();
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(2)).until(() -> reads.get() == 1);
            for (int i = 0; i < 30; i++) {
                assertThat(guard.observedAuthorization(fence)).isFalse();
                java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
            }
            assertThat(reads).as("display polling does not drive successful denied proof refreshes").hasValue(1);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"driver-timeout", "outer-timeout", "fenced", "outage"})
    void scopedProofWaitsForBackgroundRecoveryButKeepsConfirmedFences(String fault) {
        submittedRun();
        var key = new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders");
        var reading = claims.read(key).orElseThrow();
        var scope = new PipelineIntentScope("cluster-a", 1, "cache", "orders", 1);
        var fence = new ExecutionFence(scope, WorkloadClaimFence.from(reading.claim()));
        var store = mock(DeadlineWorkloadClaimStore.class);
        when(store.withDeadline(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.any()))
                .thenAnswer(call -> call.<java.util.function.Supplier<?>>getArgument(1).get());
        var reads = new AtomicInteger();
        when(store.readPipeline(scope)).thenAnswer(call -> {
            assertThat(Thread.currentThread().getName()).isEqualTo("tapstate-scoped-proof-read");
            int attempt = reads.incrementAndGet();
            if (fault.equals("fenced")) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
            if (!fault.equals("outage") && attempt == 2) return Optional.of(reading);
            if (fault.equals("outer-timeout")) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,
                    Map.of(), new java.util.concurrent.TimeoutException());
            throw new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "MongoTimeoutException"), null);
        });
        var window = Duration.ofMillis(fault.equals("outage") ? 150 : 800);
        try (var guard = ExecutionAuthorization.scoped(new CacheBusinessScope("cluster-a", 1, "cache"),
                store, window, nanos::get, () -> true)) {
            switch (fault) {
                case "fenced" -> {
                    assertThat(guard.authorized(fence)).isFalse();
                    assertThat(reads).hasValue(1);
                }
                case "outage" -> {
                    assertThatThrownBy(() -> guard.require(fence)).isInstanceOfSatisfying(TapstateException.class,
                            e -> assertThat(e.code()).isEqualTo(IoError.STORE_UNAVAILABLE));
                    assertThat(reads.get()).isPositive().isLessThanOrEqualTo(16);
                }
                default -> {
                    assertThat(guard.require(fence)).isEqualTo(WorkloadClaimFence.from(reading.claim()));
                    assertThat(guard.requireLocal(fence)).isEqualTo(WorkloadClaimFence.from(reading.claim()));
                    assertThat(reads).hasValue(2);
                }
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void aNewCaptureRefreshesAnInFlightPredecessorOrMissingProof(boolean missing) throws Exception {
        var scope = new CacheBusinessScope("cluster-a", 1, "cache");
        var key = new WorkloadClaimKey("cluster-a", WorkloadClaimType.CAPTURE, "orders");
        var predecessor = new WorkloadClaim(key, NODE_A, 1, 0, 1, java.time.Instant.EPOCH);
        var current = new WorkloadClaim(key, NODE_A, 2, 0, 1, java.time.Instant.EPOCH);
        var expected = WorkloadClaimFence.from(current);
        var acquired = new AtomicReference<WorkloadClaimReading>();
        var readStarted = new CountDownLatch(1);
        var returnOldProof = new CountDownLatch(1);
        var store = mock(WorkloadClaimStore.class);
        when(store.read(key)).thenAnswer(call -> {
            var snapshot = acquired.get();
            if (snapshot != null) return Optional.of(snapshot);
            readStarted.countDown();
            if (!returnOldProof.await(5, TimeUnit.SECONDS)) throw new AssertionError("proof read not released");
            return missing ? Optional.empty() : Optional.of(new WorkloadClaimReading(predecessor, Duration.ZERO));
        });

        try (var guard = ExecutionAuthorization.scoped(scope, store, WINDOW, nanos::get, () -> true);
             var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            try {
                var old = callers.submit(() -> guard.requireCapture(scope, WorkloadClaimFence.from(predecessor)));
                assertThat(readStarted.await(3, TimeUnit.SECONDS)).isTrue();
                acquired.set(new WorkloadClaimReading(current, TTL));
                var next = new java.util.concurrent.FutureTask<>(() -> guard.requireCapture(scope, expected));
                var waiter = Thread.ofPlatform().daemon().start(next);
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(3))
                        .until(() -> waiter.getState() == Thread.State.TIMED_WAITING);
                returnOldProof.countDown();

                assertThatThrownBy(() -> old.get(3, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(TapstateException.class);
                assertThat(next.get(3, TimeUnit.SECONDS)).isEqualTo(expected);
                assertThat(guard.requireCaptureLocal(scope, expected)).isEqualTo(expected);
            } finally {
                returnOldProof.countDown();
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"expired", "replaced", "scope", "missing"})
    void aFreshCaptureProofStillRejectsAnExpiredReplacedOrInvalidClaim(String loss) {
        var scope = new CacheBusinessScope("cluster-a", 1, "cache");
        var key = new WorkloadClaimKey("cluster-a", WorkloadClaimType.CAPTURE, "orders");
        var current = new WorkloadClaim(key, NODE_A, 2, 0, 1, java.time.Instant.EPOCH);
        var replacement = new WorkloadClaim(key, NODE_B, 3, 0, 1, java.time.Instant.EPOCH);
        var store = mock(WorkloadClaimStore.class);
        switch (loss) {
            case "expired" -> when(store.read(key)).thenReturn(
                    Optional.of(new WorkloadClaimReading(current, Duration.ZERO)));
            case "replaced" -> when(store.read(key)).thenReturn(
                    Optional.of(new WorkloadClaimReading(replacement, TTL)));
            case "scope" -> when(store.read(key)).thenThrow(new TapstateException(IoError.CACHE_BUSINESS_FENCED, Map.of(), null));
            case "missing" -> when(store.read(key)).thenReturn(Optional.empty());
            default -> throw new AssertionError(loss);
        }

        try (var guard = ExecutionAuthorization.scoped(scope, store, WINDOW, nanos::get, () -> true)) {
            assertThatThrownBy(() -> guard.requireCapture(scope, WorkloadClaimFence.from(current)))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
            verify(store).read(key);
        }
    }

    @Test void aSlowScopedProofIsSharedWithoutBlockingAnotherPipeline() throws Exception {
        submittedRun();
        var orders = new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders");
        var inventory = new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "inventory");
        var acquired = claims.acquire(inventory, NODE_A, 7, TTL).claim();
        claims.advanceExecution(acquired, 7, Set.of("node-a")).orElseThrow();
        var orderReading = claims.read(orders).orElseThrow();
        var inventoryReading = claims.read(inventory).orElseThrow();
        var orderScope = new PipelineIntentScope("cluster-a", 1, "cache", "orders", 1);
        var inventoryScope = new PipelineIntentScope("cluster-a", 1, "cache", "inventory", 1);
        var orderFence = new ExecutionFence(orderScope, WorkloadClaimFence.from(orderReading.claim()));
        var inventoryFence = new ExecutionFence(inventoryScope, WorkloadClaimFence.from(inventoryReading.claim()));
        var store = mock(WorkloadClaimStore.class);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var reads = new AtomicInteger();
        when(store.readPipeline(orderScope)).thenAnswer(call -> {
            reads.incrementAndGet();
            entered.countDown();
            assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            return Optional.of(orderReading);
        });
        when(store.readPipeline(inventoryScope)).thenReturn(Optional.of(inventoryReading));

        try (var guard = ExecutionAuthorization.scoped(new CacheBusinessScope("cluster-a", 1, "cache"),
                store, WINDOW, nanos::get, () -> true);
             var workers = Executors.newFixedThreadPool(3)) {
            try {
                var first = workers.submit(() -> guard.require(orderFence));
                assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
                var second = workers.submit(() -> guard.require(orderFence));
                var independent = workers.submit(() -> guard.require(inventoryFence));
                assertThat(independent.get(2, TimeUnit.SECONDS)).isEqualTo(WorkloadClaimFence.from(inventoryReading.claim()));
                assertThat(first.isDone()).isFalse();
                assertThat(second.isDone()).isFalse();
                release.countDown();
                assertThat(first.get(2, TimeUnit.SECONDS)).isEqualTo(WorkloadClaimFence.from(orderReading.claim()));
                assertThat(second.get(2, TimeUnit.SECONDS)).isEqualTo(WorkloadClaimFence.from(orderReading.claim()));
                assertThat(reads).hasValue(1);
            } finally { release.countDown(); }
        }
    }

    @Test void aTimedOutCallerDoesNotOverlapTheStillRunningStoreRead() throws Exception {
        submittedRun();
        var key = new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders");
        var reading = claims.read(key).orElseThrow();
        var scope = new PipelineIntentScope("cluster-a", 1, "cache", "orders", 1);
        var fence = new ExecutionFence(scope, WorkloadClaimFence.from(reading.claim()));
        var store = mock(DeadlineWorkloadClaimStore.class);
        var reads = new AtomicInteger();
        var calls = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var timedOut = new CountDownLatch(1);

        try (var workers = Executors.newFixedThreadPool(2);
             var guard = ExecutionAuthorization.scoped(new CacheBusinessScope("cluster-a", 1, "cache"),
                     store, Duration.ofMillis(600), nanos::get, () -> true)) {
            try {
                when(store.readPipeline(scope)).thenAnswer(call -> {
                    if (reads.incrementAndGet() == 1) {
                        entered.countDown();
                        assertThat(release.await(3, TimeUnit.SECONDS)).isTrue();
                    }
                    return Optional.of(reading);
                });
                when(store.withDeadline(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.any()))
                        .thenAnswer(call -> {
                            var operation = call.<java.util.function.Supplier<?>>getArgument(1);
                            if (calls.incrementAndGet() != 1) return operation.get();
                            workers.submit(operation::get);
                            assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
                            timedOut.countDown();
                            throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(),
                                    new java.util.concurrent.TimeoutException());
                        });

                var waiter = workers.submit(() -> guard.require(fence));
                assertThat(timedOut.await(2, TimeUnit.SECONDS)).isTrue();
                Thread.sleep(450);
                assertThat(reads).hasValue(1);
                assertThat(calls).hasValue(1);
                release.countDown();
                assertThat(waiter.get(2, TimeUnit.SECONDS)).isEqualTo(WorkloadClaimFence.from(reading.claim()));
                assertThat(reads).hasValue(2);
            } finally { release.countDown(); }
        }
    }

    @Test void aLocalCompletionCheckNeverRefreshesAnAbsentOrExpiredProof() {
        var fence=submittedRun();var observed=org.mockito.Mockito.spy(claims);
        try(var guard=new ExecutionAuthorization("cluster-a",observed,Duration.ofDays(1),nanos::get)) {
            assertThatThrownBy(() -> guard.requireLocal(fence)).isInstanceOf(TapstateException.class);
            org.mockito.Mockito.verifyNoInteractions(observed);
            var proof=guard.require(fence);org.mockito.Mockito.clearInvocations(observed);
            assertThat(guard.requireLocal(fence)).isEqualTo(proof);
            nanos.set(TTL.plusSeconds(1).toNanos());
            assertThatThrownBy(() -> guard.requireLocal(fence)).isInstanceOf(TapstateException.class);
            org.mockito.Mockito.verifyNoInteractions(observed);
        }
    }

    @Test
    void everySubmissionTakesTheNextExecutionGenerationEvenWhenNobodyElseTookTheClaim() {
        PipelineActuationOwnership nodeA = ownership(NODE_A);
        assertThat(nodeA.permit("orders").granted()).isTrue();

        ExecutionFence first = nodeA.beginExecution("orders").fence();
        ExecutionFence second = nodeA.beginExecution("orders").fence();

        assertThat(first.executionGeneration()).isEqualTo(1);
        assertThat(second.executionGeneration())
                .as("the same holder resubmitting is still a different run").isEqualTo(2);
        assertThat(second.claimGeneration())
                .as("and it is not a change of ownership").isEqualTo(first.claimGeneration());
    }

    @Test
    void aMemberThatNoLongerHoldsThePipelineIsRefusedARunToSubmit() {
        PipelineActuationOwnership nodeA = ownership(NODE_A);
        assertThat(nodeA.permit("orders").granted()).isTrue();

        // The lease ran out and the next member took it over.
        claims.elapse(TTL.plusSeconds(1));
        assertThat(ownership(NODE_B).permit("orders").granted()).isTrue();

        PipelineActuationOwnership.Execution refused = nodeA.beginExecution("orders");

        assertThat(refused.allowed()).isFalse();
        assertThat(refused.fence()).isNull();
    }

    @Test
    void aRunWhoseGenerationsAreStillCurrentKeepsWritingAndAcknowledging() {
        ExecutionFence fence = submittedRun();
        CountingWriter target = new CountingWriter();
        AtomicInteger acked = new AtomicInteger();
        ExecutionAuthorization guard = guard(claims);

        SinkWriter writer = FencedSinkWriterFactory.guarded(target, fence, guard);
        SinkAck ack = FencedSinkAckFactory.guarded((chain, position) -> acked.incrementAndGet(), fence, guard);
        writer.write(List.of());
        writer.write(List.of());
        ack.advance("orders", new ChainPosition(new SourceOrder(1, 1), "w1"));

        assertThat(target.batches).hasValue(2);
        assertThat(acked).hasValue(1);
    }

    @Test
    void aGuardedRootDeleteNeedsBothTheCurrentExecutionAndAGuardedTarget() throws Exception {
        var fence = submittedRun();
        var authorization = guard(claims);
        var row = Envelope.delete(1, "orders", Map.of("id", 1), null);
        var owners = List.of("id");
        var receipt = mock(NestDeleteWriter.Receipt.class);
        var target = mock(SinkWriter.class, withSettings().extraInterfaces(NestDeleteWriter.class));
        var guardedTarget = (NestDeleteWriter) target;
        var accepted = new WriteResult(0, 1);
        when(guardedTarget.deleteNestRoot(row, true, owners, receipt))
                .thenReturn(CompletableFuture.completedFuture(accepted));
        try (var writer = FencedSinkWriterFactory.guarded(target, fence, authorization);
                var ordinary = FencedSinkWriterFactory.guarded(new CountingWriter(), fence, authorization)) {
            assertThat(((NestDeleteWriter) writer).deleteNestRoot(row, true, owners, receipt).toCompletableFuture().join())
                    .isEqualTo(accepted);
            assertThatThrownBy(() -> ((NestDeleteWriter) ordinary).deleteNestRoot(row, true, owners, receipt))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(NestError.ROOT_DELETE_UNPROVEN));

            claims.elapse(TTL.plusSeconds(1));
            var newOwner = ownership(NODE_B);
            assertThat(newOwner.permit("orders").granted()).isTrue();
            assertThat(newOwner.beginExecution("orders").allowed()).isTrue();
            nanos.addAndGet(WINDOW.toNanos());
            assertThatThrownBy(() -> ((NestDeleteWriter) writer).deleteNestRoot(row, true, owners, receipt))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(EngineError.EXECUTION_NOT_AUTHORIZED));
            verify(guardedTarget).deleteNestRoot(row, true, owners, receipt);
        }
    }

    @Test
    void aSinkFailureOnAnotherMemberMarksItsRunBeforeTheFailedWriteIsReported() {
        ExecutionFence fence = submittedRun();
        CompletableFuture<WriteResult> write = new CompletableFuture<>();
        SinkWriter sink = new SinkWriter() {
            @Override
            public CompletionStage<WriteResult> write(List<Envelope> records) {
                return write;
            }

            @Override
            public void close() {
            }
        };
        CompletionStage<WriteResult> guarded = FencedSinkWriterFactory.guarded(sink, fence, guard(claims))
                .write(List.of());

        write.completeExceptionally(new TapstateException(ConnectorError.WRITE_FAILED,
                Map.of("connector", "e2e_file", "detail", "sink refused the write"), null));

        assertThatThrownBy(() -> guarded.toCompletableFuture().join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(TapstateException.class);
        WorkloadClaim marked = claims.read(new WorkloadClaimKey(
                "cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders")).orElseThrow().claim();
        assertThat(marked.failureClaimGeneration()).isEqualTo(fence.claimGeneration());
        assertThat(marked.failureAfterMemberLoss()).isFalse();
    }

    @Test
    void anUnconfirmedReceiptMarksItsRunEvenWhenTheWriteStageSucceeded() {
        ExecutionFence fence = submittedRun();
        var key = new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders");
        var batch = List.of(Envelope.insert(1L, "orders", Map.of("id", 1), null));
        var receipt = new WriteResult(1, 0);
        var failure = unconfirmedReceipt();
        var fact = new FailureFact(failure);
        var sink = mock(SinkWriter.class);
        when(sink.write(batch)).thenReturn(CompletableFuture.completedFuture(receipt));
        when(sink.failureFact(failure)).thenReturn(fact);

        try (var authorization = guard(claims);
                var writer = FencedSinkWriterFactory.guarded(sink, fence, authorization)) {
            assertThat(writer.write(batch).toCompletableFuture().join()).isEqualTo(receipt);
            assertThat(claims.read(key).orElseThrow().claim().failureClaimGeneration()).isZero();

            assertThat(writer.failureFact(failure)).isSameAs(fact);

            var marked = claims.read(key).orElseThrow().claim();
            assertThat(marked.failureClaimGeneration()).isEqualTo(fence.claimGeneration());
            assertThat(marked.failureAfterMemberLoss()).isFalse();
        }
    }

    @Test
    void otherWriterDiagnosticsAreForwardedWithoutMarkingTheRun() {
        ExecutionFence fence = submittedRun();
        var key = new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders");
        var sink = mock(SinkWriter.class);
        var coordinated = new TapstateException(EngineError.KEY_MOVE_WRITE_UNCONFIRMED,
                Map.of("expected", 1, "accepted", 0L), null);

        try (var authorization = guard(claims);
                var writer = FencedSinkWriterFactory.guarded(sink, fence, authorization)) {
            for (var failure : List.of(coordinated, new IllegalStateException("writer failed"))) {
                var fact = new FailureFact(failure);
                when(sink.failureFact(failure)).thenReturn(fact);
                assertThat(writer.failureFact(failure)).isSameAs(fact);
                assertThat(claims.read(key).orElseThrow().claim().failureClaimGeneration()).isZero();
            }
        }
    }

    @Test
    void aReceiptFailureReportedAfterClosingDoesNotMarkTheRun() {
        ExecutionFence fence = submittedRun();
        var key = new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders");
        var failure = unconfirmedReceipt();
        var sink = mock(SinkWriter.class);

        try (var authorization = guard(claims)) {
            var writer = FencedSinkWriterFactory.guarded(sink, fence, authorization);
            writer.close();

            assertThat(writer.failureFact(failure)).isEqualTo(FailureFact.unavailable(failure));
            assertThat(claims.read(key).orElseThrow().claim().failureClaimGeneration()).isZero();
            verify(sink, never()).failureFact(failure);
        }
    }

    private static TapstateException unconfirmedReceipt() {
        return new TapstateException(EngineError.SINK_WRITE_UNCONFIRMED,
                Map.of("expected", 1, "accepted", 0L), null);
    }

    @Test
    void aSynchronousSinkFailureMarksItsRunBeforeTheWriteThrows() {
        ExecutionFence fence = submittedRun();
        TapstateException failure = new TapstateException(ConnectorError.WRITE_FAILED,
                Map.of("connector", "e2e_file", "detail", "sink refused the write"), null);
        SinkWriter sink = new SinkWriter() {
            @Override
            public CompletionStage<WriteResult> write(List<Envelope> records) {
                throw failure;
            }

            @Override
            public void close() {
            }
        };

        assertThatThrownBy(() -> FencedSinkWriterFactory.guarded(sink, fence, guard(claims)).write(List.of()))
                .isSameAs(failure);
        WorkloadClaim marked = claims.read(new WorkloadClaimKey(
                "cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders")).orElseThrow().claim();
        assertThat(marked.failureClaimGeneration()).isEqualTo(fence.claimGeneration());
        assertThat(marked.failureAfterMemberLoss()).isFalse();
    }

    @Test
    void aDeferredSnapshotPreparationFailureMarksItsCurrentRun() {
        ExecutionFence fence = submittedRun();
        var sink = mock(SinkWriter.class);
        var failure = new TapstateException(ConnectorError.WRITE_FAILED,
                Map.of("connector", "mongodb", "detail", "empty snapshot target preparation failed"), null);
        doThrow(failure).when(sink).snapshotDelivered("orders");

        try (var authorization = guard(claims)) {
            var writer = FencedSinkWriterFactory.guarded(sink, fence, authorization);
            assertThatThrownBy(() -> writer.snapshotDelivered("orders")).isSameAs(failure);
        }

        verify(sink).snapshotDelivered("orders");
        var key = new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders");
        var marked = claims.read(key).orElseThrow().claim();
        assertThat(marked.failureClaimGeneration()).isEqualTo(fence.claimGeneration());
        assertThat(marked.failureAfterMemberLoss()).isFalse();
    }

    @Test
    void anUnreachableClaimStoreDoesNotReplaceASynchronousSinkFailure() {
        ExecutionFence fence = submittedRun();
        TapstateException failure = new TapstateException(ConnectorError.WRITE_FAILED,
                Map.of("connector", "e2e_file", "detail", "sink refused the write"), null);
        SinkWriter sink = new SinkWriter() {
            @Override
            public CompletionStage<WriteResult> write(List<Envelope> records) {
                throw failure;
            }

            @Override
            public void close() {
            }
        };
        WorkloadClaimStore unreachableOnFailure = new UnreachableAfterFirstRead(claims);

        assertThatThrownBy(() -> FencedSinkWriterFactory.guarded(sink, fence,
                guard(unreachableOnFailure)).write(List.of()))
                .as("the claim store cannot replace the connector's coded failure")
                .isSameAs(failure);
        WorkloadClaim unmarked = claims.read(new WorkloadClaimKey(
                "cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders")).orElseThrow().claim();
        assertThat(unmarked.failureClaimGeneration()).isZero();
    }

    @Test
    void aLateSinkFailureCannotMarkTheExecutionThatReplacedIt() {
        ExecutionFence first = submittedRun();
        CompletableFuture<WriteResult> write = new CompletableFuture<>();
        SinkWriter sink = new SinkWriter() {
            @Override
            public CompletionStage<WriteResult> write(List<Envelope> records) {
                return write;
            }

            @Override
            public void close() {
            }
        };
        CompletionStage<WriteResult> guarded = FencedSinkWriterFactory.guarded(sink, first, guard(claims))
                .write(List.of());

        claims.elapse(TTL.plusSeconds(1));
        PipelineActuationOwnership nodeB = ownership(NODE_B);
        assertThat(nodeB.permit("orders").granted()).isTrue();
        ExecutionFence replacement = nodeB.beginExecution("orders").fence();
        assertThat(replacement.executionGeneration()).isGreaterThan(first.executionGeneration());

        write.completeExceptionally(new TapstateException(ConnectorError.WRITE_FAILED,
                Map.of("connector", "e2e_file", "detail", "the old write finished late"), null));

        assertThatThrownBy(() -> guarded.toCompletableFuture().join())
                .isInstanceOf(CompletionException.class);
        WorkloadClaim current = claims.read(new WorkloadClaimKey(
                "cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders")).orElseThrow().claim();
        assertThat(current.failureClaimGeneration()).isZero();
    }

    /**
     * A run taken down for something else - a member it ran on going away - closes its writers while a
     * write is still under way, and a connector let go under a write ends it in its coded failure. That
     * failure is the closing's doing, not the target refusing anything. Filed as the sink's own, it would
     * outrank the departure that actually ended the run, and the run would stay failed instead of being
     * rebuilt, with nothing in any log to say why.
     */
    @Test
    void aWriteItsOwnClosingBreaksDoesNotMarkTheRun() {
        ExecutionFence fence = submittedRun();
        CompletableFuture<WriteResult> write = new CompletableFuture<>();
        SinkWriter sink = new SinkWriter() {
            @Override
            public CompletionStage<WriteResult> write(List<Envelope> records) {
                return write;
            }

            @Override
            public void close() {
                // What a connector let go under a write does with it.
                write.completeExceptionally(new TapstateException(ConnectorError.WRITE_FAILED,
                        Map.of("connector", "mongodb", "detail", "state should be: open"), null));
            }
        };
        SinkWriter guarded = FencedSinkWriterFactory.guarded(sink, fence, guard(claims));
        CompletionStage<WriteResult> underWay = guarded.write(List.of());

        guarded.close();

        assertThatThrownBy(() -> underWay.toCompletableFuture().join())
                .as("the write still fails where it is reported: nothing it carried landed")
                .isInstanceOf(CompletionException.class);
        WorkloadClaim current = claims.read(new WorkloadClaimKey(
                "cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders")).orElseThrow().claim();
        assertThat(current.failureClaimGeneration())
                .as("what ended the run is for its driver to judge; a write the run's own closing broke is "
                        + "not the sink failing")
                .isZero();
    }

    /**
     * The same closing, seen from the member driving the run: one of the three members the run was planned
     * over leaves, the run is taken down with a write still under way on a member that stayed, and that
     * write fails as its connector is let go. The departure is what ended the run, so the run is rebuilt.
     */
    @Test
    void aRunAMemberLeftIsRebuiltThoughItsClosingBrokeAWriteUnderWay() {
        membership.canCommit(Set.of("node-a", "node-b", "node-c"));
        PipelineActuationOwnership nodeA = ownership(NODE_A);
        assertThat(nodeA.permit("orders").granted()).isTrue();
        ExecutionFence fence = nodeA.beginExecution("orders").fence();
        CompletableFuture<WriteResult> write = new CompletableFuture<>();
        SinkWriter sink = new SinkWriter() {
            @Override
            public CompletionStage<WriteResult> write(List<Envelope> records) {
                return write;
            }

            @Override
            public void close() {
                write.completeExceptionally(new TapstateException(ConnectorError.WRITE_FAILED,
                        Map.of("connector", "mongodb", "detail", "state should be: open"), null));
            }
        };
        SinkWriter guarded = FencedSinkWriterFactory.guarded(sink, fence, guard(claims));
        guarded.write(List.of());

        membership.canCommit(Set.of("node-a", "node-b"));
        guarded.close();

        assertThat(new ClusterRebuildAdmission(nodeA, TTL, Duration.ofSeconds(30), nanos::get).admits("orders"))
                .as("node-c went away under the run; the write its closing broke on node-a says nothing "
                        + "about the pipeline, so the run is rebuilt rather than left failed")
                .isTrue();
    }

    @Test
    void aSupersededRunStopsWritingAndAcknowledgingOnceItsOwnWindowIsOver() {
        ExecutionFence fence = submittedRun();
        CountingWriter target = new CountingWriter();
        AtomicInteger acked = new AtomicInteger();
        ExecutionAuthorization guard = guard(claims);
        SinkWriter writer = FencedSinkWriterFactory.guarded(target, fence, guard);
        SinkAck ack = FencedSinkAckFactory.guarded((chain, position) -> acked.incrementAndGet(), fence, guard);
        writer.write(List.of());

        // The pipeline changes hands and the next owner submits its own run, so both generations move.
        claims.elapse(TTL.plusSeconds(1));
        PipelineActuationOwnership nodeB = ownership(NODE_B);
        assertThat(nodeB.permit("orders").granted()).isTrue();
        assertThat(nodeB.beginExecution("orders").allowed()).isTrue();
        int writtenBefore = target.batches.get();
        int ackedBefore = acked.get();

        // Still inside this member's window, it is acting on the reading it last took.
        writer.write(List.of());
        assertThat(target.batches.get() - writtenBefore)
                .as("the local window is what bounds this, and it has not closed yet").isEqualTo(1);

        nanos.addAndGet(WINDOW.toNanos());

        assertThatThrownBy(() -> writer.write(List.of()))
                .isInstanceOf(TapstateException.class)
                .extracting(thrown -> ((TapstateException) thrown).code())
                .isEqualTo(EngineError.EXECUTION_NOT_AUTHORIZED);
        assertThatThrownBy(() -> ack.advance("orders", new ChainPosition(new SourceOrder(1, 2), "w2")))
                .isInstanceOf(TapstateException.class);
        assertThat(target.batches.get() - writtenBefore - 1)
                .as("no batch of a superseded run is sent after its local deadline").isZero();
        assertThat(acked.get() - ackedBefore)
                .as("and no durable position is advanced by it either").isZero();
    }

    @Test
    void aRunItsOwnHolderRebuiltOverStopsWritingAndAcknowledgingAtItsDeadline() {
        PipelineActuationOwnership nodeA = ownership(NODE_A);
        assertThat(nodeA.permit("orders").granted()).isTrue();
        ExecutionFence fence = nodeA.beginExecution("orders").fence();
        CountingWriter target = new CountingWriter();
        AtomicInteger acked = new AtomicInteger();
        ExecutionAuthorization guard = guard(claims);
        SinkWriter writer = FencedSinkWriterFactory.guarded(target, fence, guard);
        SinkAck ack = FencedSinkAckFactory.guarded((chain, position) -> acked.incrementAndGet(), fence, guard);
        writer.write(List.of());

        // A member went out from under the run and the member already driving the pipeline rebuilt it.
        // Nobody took the pipeline over, so this is the supersession the claim generation cannot see:
        // it stands still, and the two runs are told apart by the execution generation alone.
        ExecutionFence rebuilt = nodeA.beginExecution("orders").fence();
        assertThat(rebuilt.claimGeneration())
                .as("the same member is still driving it, so ownership did not change hands")
                .isEqualTo(fence.claimGeneration());
        assertThat(rebuilt.executionGeneration())
                .as("and the rebuild is a different run all the same")
                .isEqualTo(fence.executionGeneration() + 1);

        int writtenBefore = target.batches.get();
        nanos.addAndGet(WINDOW.toNanos());

        assertThatThrownBy(() -> writer.write(List.of()))
                .as("a member that holds the two generations as one number cannot tell a rebuilt-over run"
                        + " from the run that replaced it, and keeps writing on behalf of both")
                .isInstanceOf(TapstateException.class)
                .extracting(thrown -> ((TapstateException) thrown).code())
                .isEqualTo(EngineError.EXECUTION_NOT_AUTHORIZED);
        assertThatThrownBy(() -> ack.advance("orders", new ChainPosition(new SourceOrder(1, 2), "w2")))
                .isInstanceOf(TapstateException.class);
        assertThat(target.batches.get() - writtenBefore)
                .as("no batch of the rebuilt-over run is sent after its local deadline").isZero();
        assertThat(acked)
                .as("and no durable position is advanced by it either").hasValue(0);
    }

    /**
     * A sink reports through the ack bound to it as a writer, and reports bounds as well as positions - so
     * holding a run to its fence has to reach both, through the binding. The guard used to wrap the member's
     * ack alone: binding a writer then answered with the guarded ack itself, the writer's progress went
     * nowhere, and a bound was dropped without a word.
     *
     * <p>Starting the run's accounting is held the same way, on the member that starts it: a superseded run
     * starting it again would take the accounting over from the run that replaced it.
     */
    @Test
    void aRebuiltOverRunsWritersStopLandingAnythingAndItCannotStartItsAccountingAgain() {
        PipelineActuationOwnership nodeA = ownership(NODE_A);
        assertThat(nodeA.permit("orders").granted()).isTrue();
        ExecutionFence fence = nodeA.beginExecution("orders").fence();
        ExecutionAuthorization guard = guard(claims);
        List<String> landed = new ArrayList<>();
        SinkAck asTheWriter = new SinkAck() {
            @Override
            public void advance(String chain, ChainPosition position) {
                landed.add("advance");
            }

            @Override
            public void bounded(String chain, SourceOrder through) {
                landed.add("bounded");
            }
        };
        SinkAck onTheMember = new SinkAck() {
            @Override
            public void advance(String chain, ChainPosition position) {
                landed.add("unbound");
            }

            @Override
            public SinkAck forWriter(String writerId) {
                landed.add("bound " + writerId);
                return asTheWriter;
            }
        };
        SinkAck writer = FencedSinkAckFactory.guarded(onTheMember, fence, guard).forWriter("serve.s#0");
        HazelcastInstance coordinator = mock(HazelcastInstance.class);
        ConcurrentMap<String, Object> context = new ConcurrentHashMap<>();
        context.put(ExecutionAuthorization.USER_CONTEXT_KEY, guard);
        when(coordinator.getUserContext()).thenReturn(context);
        List<Map<String, List<String>>> started = new ArrayList<>();
        SinkAckFactory accounting = new SinkAckFactory() {
            @Override
            public SinkAck resolve(HazelcastInstance member) {
                return onTheMember;
            }

            @Override
            public void beginRun(HazelcastInstance member, Map<String, List<String>> writersByChain) {
                started.add(writersByChain);
            }
        };
        SinkAckFactory fenced = FencedSinkAckFactory.heldTo(accounting, fence);

        fenced.beginRun(coordinator, Map.of("orders", List.of("serve.s#0")));
        writer.advance("orders", new ChainPosition(new SourceOrder(1, 1), "w1"));
        writer.bounded("orders", new SourceOrder(1, 2));
        assertThat(started).hasSize(1);
        assertThat(landed).containsExactly("bound serve.s#0", "advance", "bounded");

        nodeA.beginExecution("orders");
        nanos.addAndGet(WINDOW.toNanos());

        assertThatThrownBy(() -> writer.advance("orders", new ChainPosition(new SourceOrder(1, 3), "w3")))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> writer.bounded("orders", new SourceOrder(1, 4)))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> fenced.beginRun(coordinator, Map.of("orders", List.of("serve.s#0"))))
                .isInstanceOf(TapstateException.class);
        assertThat(landed)
                .as("nothing the rebuilt-over run's writer says lands, positions and bounds alike")
                .containsExactly("bound serve.s#0", "advance", "bounded");
        assertThat(started).as("and it does not start its accounting over the run that replaced it").hasSize(1);
    }

    /**
     * Preparing a run's target tables is held to the run like writing into them: a clear is a write, and a run
     * that has been rebuilt over clearing a table after its replacement started writing into it would take the
     * replacement's rows with it.
     */
    @Test
    void aRebuiltOverRunCannotPrepareItsTargetsAgain() {
        PipelineActuationOwnership nodeA = ownership(NODE_A);
        assertThat(nodeA.permit("orders").granted()).isTrue();
        ExecutionFence fence = nodeA.beginExecution("orders").fence();
        ExecutionAuthorization guard = guard(claims);
        HazelcastInstance coordinator = mock(HazelcastInstance.class);
        ConcurrentMap<String, Object> context = new ConcurrentHashMap<>();
        context.put(ExecutionAuthorization.USER_CONTEXT_KEY, guard);
        when(coordinator.getUserContext()).thenReturn(context);
        List<String> prepared = new ArrayList<>();
        SupplierEx<? extends SinkWriter> fenced =
                FencedSinkWriterFactory.heldTo(new PreparingWriters(prepared), fence);

        assertThat(fenced).isInstanceOf(PreparesTargets.class);
        ((PreparesTargets) fenced).prepareTargets(coordinator);
        assertThat(prepared).hasSize(1);

        nodeA.beginExecution("orders");
        nanos.addAndGet(WINDOW.toNanos());

        assertThatThrownBy(() -> ((PreparesTargets) fenced).prepareTargets(coordinator))
                .isInstanceOf(TapstateException.class)
                .extracting(thrown -> ((TapstateException) thrown).code())
                .isEqualTo(EngineError.EXECUTION_NOT_AUTHORIZED);
        assertThat(prepared).as("nothing prepared for the run that was rebuilt over").hasSize(1);
    }

    @Test
    void writerSlotsSurviveOriginalRunFencingAndTargetPreparationWrapping() throws Exception {
        var fence=submittedRun();var opened=new ArrayList<String>();
        class IndexedPreparing implements io.tapstate.runtime.engine.IndexedSinkWriterFactory,PreparesTargets {
            public SinkWriter getEx(){throw new AssertionError("the stable writer coordinates were discarded");}
            public SinkWriter forWriter(int member,int local){opened.add(member+":"+local);return new CountingWriter();}
            public void prepareTargets(HazelcastInstance member){}
        }
        try(var authorization=guard(claims);var hazelcast=org.mockito.Mockito.mockStatic(com.hazelcast.core.Hazelcast.class)) {
            var member=mock(HazelcastInstance.class);when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>(Map.of(ExecutionAuthorization.USER_CONTEXT_KEY,authorization)));
            hazelcast.when(com.hazelcast.core.Hazelcast::getAllHazelcastInstances).thenReturn(Set.of(member));
            var wrapped=FencedSinkWriterFactory.heldTo(new IndexedPreparing(),fence);
            assertThat(wrapped).isInstanceOf(io.tapstate.runtime.engine.IndexedSinkWriterFactory.class).isInstanceOf(PreparesTargets.class);
            try(var writer=((io.tapstate.runtime.engine.IndexedSinkWriterFactory)wrapped).forWriter(2,3)){writer.write(List.of());}
            assertThat(opened).containsExactly("2:3");
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"throw", "failed", "partial", "complete"})
    void onlyACompleteTargetReceiptConfirmsSnapshotDispatch(String outcome) {
        var fence = submittedRun();
        var sink = mock(SinkWriter.class);
        var load = mock(ScopedNestLoad.class);
        var delivery = mock(ScopedNestLoad.Bound.class);
        var confirm = mock(Runnable.class);
        var batch = List.of(Envelope.read(1, "orders", Map.of("id", 1), null),
                Envelope.read(2, "orders", Map.of("id", 2), null));
        var failure = new TapstateException(ConnectorError.WRITE_FAILED,
                Map.of("connector", "test", "detail", "response lost"), null);
        var receipt = new WriteResult(outcome.equals("partial") ? 1 : 2);
        when(delivery.dispatch(batch)).thenReturn(confirm);
        switch (outcome) {
            case "throw" -> when(sink.write(batch)).thenThrow(failure);
            case "failed" -> when(sink.write(batch)).thenReturn(CompletableFuture.failedFuture(failure));
            default -> when(sink.write(batch)).thenReturn(CompletableFuture.completedFuture(receipt));
        }
        try (var authorization = guard(claims);
                var hazelcast = org.mockito.Mockito.mockStatic(com.hazelcast.core.Hazelcast.class)) {
            var member = mock(HazelcastInstance.class);
            when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>(Map.of(ExecutionAuthorization.USER_CONTEXT_KEY, authorization)));
            hazelcast.when(com.hazelcast.core.Hazelcast::getAllHazelcastInstances).thenReturn(Set.of(member));
            when(load.bind(member)).thenReturn(delivery);
            try (var writer = FencedSinkWriterFactory.heldTo(() -> sink, fence, load).get()) {
                switch (outcome) {
                    case "throw" -> assertThatThrownBy(() -> writer.write(batch)).isSameAs(failure);
                    case "failed" -> assertThatThrownBy(() -> writer.write(batch).toCompletableFuture().join()).hasCause(failure);
                    default -> assertThat(writer.write(batch).toCompletableFuture().join()).isEqualTo(receipt);
                }
                var order = org.mockito.Mockito.inOrder(delivery, sink, confirm);
                order.verify(delivery).dispatch(batch);
                order.verify(sink).write(batch);
                if (outcome.equals("complete")) order.verify(confirm).run();
                else verify(confirm, never()).run();
            }
        }
    }

    @Test
    void aCurrentRunOpensAndUsesItsSinkWriter() throws Exception {
        ExecutionFence fence = submittedRun();
        CountingWriter target = new CountingWriter();
        try (ExecutionAuthorization authorization = guard(claims);
                var hazelcast = org.mockito.Mockito.mockStatic(com.hazelcast.core.Hazelcast.class)) {
            HazelcastInstance member = mock(HazelcastInstance.class);
            when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>(Map.of(ExecutionAuthorization.USER_CONTEXT_KEY, authorization)));
            hazelcast.when(com.hazelcast.core.Hazelcast::getAllHazelcastInstances).thenReturn(Set.of(member));
            try (SinkWriter writer = FencedSinkWriterFactory.heldTo(() -> target, fence).get()) {
                writer.write(List.of());
            }
            assertThat(target.batches).hasValue(1);
        }
    }

    @Test
    void aSupersededRunCannotOpenItsSinkConnector() {
        PipelineActuationOwnership nodeA = ownership(NODE_A);
        assertThat(nodeA.permit("orders").granted()).isTrue();
        ExecutionFence old = nodeA.beginExecution("orders").fence();
        nodeA.beginExecution("orders");
        AtomicInteger opened = new AtomicInteger();
        try (ExecutionAuthorization authorization = guard(claims);
                var hazelcast = org.mockito.Mockito.mockStatic(com.hazelcast.core.Hazelcast.class)) {
            HazelcastInstance member = mock(HazelcastInstance.class);
            when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>(Map.of(ExecutionAuthorization.USER_CONTEXT_KEY, authorization)));
            hazelcast.when(com.hazelcast.core.Hazelcast::getAllHazelcastInstances).thenReturn(Set.of(member));
            SupplierEx<? extends SinkWriter> factory = FencedSinkWriterFactory.heldTo(() -> {
                opened.incrementAndGet();
                return new CountingWriter();
            }, old);
            assertThatThrownBy(factory::get).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(EngineError.EXECUTION_NOT_AUTHORIZED));
            assertThat(opened).as("plugin construction and init belong behind the run guard").hasValue(0);
        }
    }

    @Test
    void losingAuthorityDuringSinkOpenClosesTheUnpublishedWriter() {
        ExecutionFence fence = submittedRun();
        AtomicInteger closed = new AtomicInteger();
        try (ExecutionAuthorization authorization = guard(claims);
                var hazelcast = org.mockito.Mockito.mockStatic(com.hazelcast.core.Hazelcast.class)) {
            HazelcastInstance member = mock(HazelcastInstance.class);
            when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>(Map.of(ExecutionAuthorization.USER_CONTEXT_KEY, authorization)));
            hazelcast.when(com.hazelcast.core.Hazelcast::getAllHazelcastInstances).thenReturn(Set.of(member));
            SupplierEx<? extends SinkWriter> factory = FencedSinkWriterFactory.heldTo(() -> {
                elapse(TTL.plusSeconds(1));
                return new SinkWriter() {
                    @Override public CompletionStage<WriteResult> write(List<Envelope> records) {
                        throw new AssertionError("an unpublished writer must not write");
                    }
                    @Override public void close() { closed.incrementAndGet(); }
                };
            }, fence);
            assertThatThrownBy(factory::get).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(EngineError.EXECUTION_NOT_AUTHORIZED));
            assertThat(closed).as("a blocked open cannot leak its connector after losing the run").hasValue(1);
        }
    }

    /** Writers of tables prepared for them, recording each preparing. */
    private static final class PreparingWriters implements SupplierEx<SinkWriter>, PreparesTargets {

        private static final long serialVersionUID = 1L;

        private final transient List<String> prepared;

        PreparingWriters(List<String> prepared) {
            this.prepared = prepared;
        }

        @Override
        public void prepareTargets(HazelcastInstance coordinator) {
            prepared.add("prepared");
        }

        @Override
        public SinkWriter getEx() {
            return new CountingWriter();
        }
    }

    @Test
    void aRunWhoseOwnerStoppedRenewingStopsAtTheLeaseEvenThoughNobodyHasTakenItOver() {
        ExecutionFence fence = submittedRun();
        CountingWriter target = new CountingWriter();
        AtomicInteger acked = new AtomicInteger();
        ExecutionAuthorization guard = guard(claims);
        SinkWriter writer = FencedSinkWriterFactory.guarded(target, fence, guard);
        SinkAck ack = FencedSinkAckFactory.guarded((chain, position) -> acked.incrementAndGet(), fence, guard);
        writer.write(List.of());

        // The member holding the pipeline goes away. It renews nothing, and no other member has yet come
        // for the claim -- so the record it left behind still carries the very generations this run was
        // submitted with, and goes on carrying them for as long as nobody takes it over.
        elapse(TTL.plusSeconds(1));
        assertThat(claims.read(new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders"))
                .orElseThrow())
                .as("the generations this member is checking against have not moved at all")
                .satisfies(reading -> {
                    assertThat(reading.claim().claimGeneration()).isEqualTo(fence.claimGeneration());
                    assertThat(reading.claim().executionGeneration()).isEqualTo(fence.executionGeneration());
                    assertThat(reading.leased()).isFalse();
                });
        int writtenBefore = target.batches.get();

        assertThatThrownBy(() -> writer.write(List.of()))
                .as("an expired lease is nobody's run, whoever ends up holding it next")
                .isInstanceOf(TapstateException.class)
                .extracting(thrown -> ((TapstateException) thrown).code())
                .isEqualTo(EngineError.EXECUTION_NOT_AUTHORIZED);
        assertThatThrownBy(() -> ack.advance("orders", new ChainPosition(new SourceOrder(1, 2), "w2")))
                .isInstanceOf(TapstateException.class);

        // Far past any refresh window: without the lease bounding it, each refresh would keep finding the
        // same matching generations and hand out another window, indefinitely.
        elapse(WINDOW.multipliedBy(20));
        assertThatThrownBy(() -> writer.write(List.of())).isInstanceOf(TapstateException.class);
        assertThat(target.batches.get() - writtenBefore).isZero();
        assertThat(acked).hasValue(0);
    }

    /**
     * The other five cases above build the guard <em>after</em> the run they ask about, so the guard has
     * nothing to be behind with. A member carrying a real run has answered for the previous one, and
     * what it answered with is what these two are about: a reading older than the run being asked about
     * is not evidence against that run, and refusing on it does not pause anything — it reaches the job
     * as an exception and ends it, which is the one thing nothing here recovers from.
     */
    @Test
    void aSecondRunFromTheSameHolderIsNotRefusedByTheReadingTakenOfTheFirst() {
        PipelineActuationOwnership nodeA = ownership(NODE_A);
        assertThat(nodeA.permit("orders").granted()).isTrue();
        ExecutionFence first = nodeA.beginExecution("orders").fence();
        ExecutionAuthorization guard = guard(claims);
        // Answering once for the first run is what leaves the reading behind, and a member that wrote a
        // single batch of it has one. The reading is still live when the second run arrives, because a
        // rebuild follows the death that caused it by about a second.
        assertThat(guard.authorized(first)).isTrue();

        ExecutionFence second = nodeA.beginExecution("orders").fence();

        assertThat(second.executionGeneration()).isGreaterThan(first.executionGeneration());
        assertThat(guard.authorized(second))
                .as("the store is the only thing that hands out a generation, so a run carrying more than"
                        + " this member has read is newer than the reading, never superseded by it")
                .isTrue();
    }

    @Test
    void takingOverALapsedClaimDoesNotLeaveThisMemberRefusingTheRunItJustSubmitted() {
        ExecutionFence dead = submittedRun();
        ExecutionAuthorization guard = guard(claims);
        assertThat(guard.authorized(dead)).isTrue();

        elapse(TTL.plusSeconds(1));
        assertThat(guard.authorized(dead))
                .as("a lapsed lease is nobody's run, and saying so is what drops this member's reading")
                .isFalse();

        // And the lapse is exactly what lets the next member have the claim, so the takeover follows it
        // at once -- well inside the interval that a refusal would otherwise keep the store unasked for.
        PipelineActuationOwnership nodeB = ownership(NODE_B);
        assertThat(nodeB.permit("orders").granted()).isTrue();
        ExecutionFence taken = nodeB.beginExecution("orders").fence();

        assertThat(guard.authorized(taken))
                .as("a member with no reading at all must go and get one rather than refuse: the run it"
                        + " would refuse here is the takeover it just submitted")
                .isTrue();
    }

    @Test
    void aMemberThatCannotRefreshStopsAtItsDeadlineRatherThanCarryingOn() {
        ExecutionFence fence = submittedRun();
        CountingWriter target = new CountingWriter();
        UnreachableAfterFirstRead store = new UnreachableAfterFirstRead(claims);
        ExecutionAuthorization guard = guard(store);
        SinkWriter writer = FencedSinkWriterFactory.guarded(target, fence, guard);

        writer.write(List.of());
        assertThat(target.batches).as("the first reading was answered").hasValue(1);

        nanos.addAndGet(WINDOW.toNanos());

        assertThatThrownBy(() -> writer.write(List.of()))
                .as("an unreachable store is not permission to keep writing")
                .isInstanceOf(TapstateException.class);
        assertThat(target.batches).hasValue(1);
        assertThat(store.reads.get())
                .as("and the refused batches do not each turn into a store round trip")
                .isLessThanOrEqualTo(2);
    }

    /** Moves both clocks together, the way waiting moves the store's lease and this member's deadline. */
    private void elapse(Duration elapsed) {
        claims.elapse(elapsed);
        nanos.addAndGet(elapsed.toNanos());
    }

    /** A run of `orders` submitted by node A, fenced by the generations the store handed it. */
    @Test
    void aStoreLeaseHeldUnderAReadingIsDroppedWhenTheReadingLosesTheClaimAndKeptWhileItHolds() {
        ExecutionFence fence = submittedRun();
        AtomicInteger dropped = new AtomicInteger();
        io.tapstate.spi.store.LeasedStateStore store = dropped::incrementAndGet;
        try (ExecutionAuthorization guard = guard(claims)) {
            guard.require(fence);
            guard.holdLease(fence, store);

            // A refresh that finds the same live claim is no reason to prove the store's lease again.
            nanos.addAndGet(WINDOW.toNanos());
            guard.require(fence);
            assertThat(dropped).hasValue(0);

            // The claim runs out and another member takes it over; the next reading drops the lease.
            claims.elapse(TTL.plusSeconds(1));
            assertThat(ownership(NODE_B).permit("orders").granted()).isTrue();
            nanos.addAndGet(WINDOW.toNanos());
            assertThatThrownBy(() -> guard.require(fence)).isInstanceOf(TapstateException.class);
            assertThat(dropped.get()).isPositive();
        }
        int beforeClose = dropped.get();
        assertThat(beforeClose).isPositive();
        java.lang.ref.Reference.reachabilityFence(store);
    }

    @Test
    void closingTheGuardDropsEveryLeaseItHolds() {
        ExecutionFence fence = submittedRun();
        AtomicInteger dropped = new AtomicInteger();
        io.tapstate.spi.store.LeasedStateStore store = dropped::incrementAndGet;
        ExecutionAuthorization guard = guard(claims);
        guard.require(fence);
        guard.holdLease(fence, store);
        guard.close();
        assertThat(dropped).hasValue(1);
        java.lang.ref.Reference.reachabilityFence(store);
    }

    private ExecutionFence submittedRun() {
        PipelineActuationOwnership nodeA = ownership(NODE_A);
        assertThat(nodeA.permit("orders").granted()).isTrue();
        PipelineActuationOwnership.Execution execution = nodeA.beginExecution("orders");
        assertThat(execution.allowed()).isTrue();
        return execution.fence();
    }

    @Test void aReadReturningAfterItsLocalWindowDoesNotAuthorizeEvenOneBatch() {
        WorkloadClaimKey key = new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders");
        var run = claims.advanceExecution(claims.acquire(key, NODE_A, 7, TTL).claim(), 7, Set.of("node-a")).orElseThrow();
        WorkloadClaimStore slow = mock(WorkloadClaimStore.class);
        when(slow.read(key)).thenAnswer(call -> {
            var captured = claims.read(key);
            nanos.addAndGet(WINDOW.plusSeconds(1).toNanos()); claims.elapse(WINDOW.plusSeconds(1));
            return captured;
        });
        try (var authorization = new ExecutionAuthorization("cluster-a", slow, WINDOW, nanos::get)) {
            assertThat(authorization.authorized(new ExecutionFence("orders", run.claimGeneration(), run.executionGeneration()))).isFalse();
        }
    }

    @Test void aReplyArrivingAfterItsOwnersLeaseBoundDoesNotAuthorizeEvenOneBatch() {
        WorkloadClaimKey key = new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders");
        var run = claims.advanceExecution(claims.acquire(key, NODE_A, 7, Duration.ofMillis(100)).claim(), 7, Set.of("node-a")).orElseThrow();
        WorkloadClaimStore slow = mock(WorkloadClaimStore.class);
        when(slow.read(key)).thenAnswer(call -> {
            var captured = claims.read(key);
            nanos.addAndGet(Duration.ofMillis(200).toNanos()); claims.elapse(Duration.ofMillis(200));
            return captured;
        });
        try (var authorization = new ExecutionAuthorization("cluster-a", slow, WINDOW, nanos::get)) {
            assertThat(authorization.authorized(new ExecutionFence("orders", run.claimGeneration(), run.executionGeneration()))).isFalse();
        }
    }

    @Test
    void aConcurrentReplacementCannotLeaveTheOldRunAuthorized() throws Exception {
        recheckAfterFinalGuard("replace");
    }

    @Test
    void aConcurrentRevocationCannotLeaveTheOldRunAuthorized() throws Exception {
        recheckAfterFinalGuard("revoke");
    }

    @Test
    void aConcurrentRefreshOfTheSameRunRemainsAuthorized() throws Exception {
        recheckAfterFinalGuard("refresh");
    }

    private void recheckAfterFinalGuard(String action) throws Exception {
        WorkloadClaimKey key = new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders");
        var run = claims.advanceExecution(claims.acquire(key, NODE_A, 7, TTL).claim(), 7, Set.of("node-a")).orElseThrow();
        ExecutionFence first = new ExecutionFence("orders", run.claimGeneration(), run.executionGeneration());
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch released = new CountDownLatch(1);
        AtomicReference<Thread> waitingThread = new AtomicReference<>();
        AtomicInteger checks = new AtomicInteger();
        try (var authorization = new ExecutionAuthorization("cluster-a", claims, WINDOW, nanos::get, () -> {
            if (Thread.currentThread() == waitingThread.get() && checks.incrementAndGet() == 2) {
                entered.countDown();
                try {
                    if (!released.await(5, TimeUnit.SECONDS)) throw new AssertionError("final guard was not released");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
            }
            return true;
        }); var executor = Executors.newSingleThreadExecutor()) {
            assertThat(authorization.authorized(first)).isTrue();
            var waiting = executor.submit(() -> {
                waitingThread.set(Thread.currentThread());
                return authorization.authorized(first);
            });
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                if (action.equals("refresh")) {
                    elapse(WINDOW);
                    assertThat(authorization.authorized(first)).isTrue();
                } else {
                    var next = claims.advanceExecution(run, 7, Set.of("node-a")).orElseThrow();
                    if (action.equals("revoke")) assertThat(claims.release(next)).isTrue();
                    assertThat(authorization.authorized(new ExecutionFence("orders", next.claimGeneration(),
                            next.executionGeneration()))).isEqualTo(action.equals("replace"));
                }
            } finally {
                released.countDown();
            }
            assertThat(waiting.get(5, TimeUnit.SECONDS)).isEqualTo(action.equals("refresh"));
        }
    }

    private ExecutionAuthorization guard(WorkloadClaimStore store) {
        return new ExecutionAuthorization("cluster-a", store, WINDOW, nanos::get);
    }

    private PipelineActuationOwnership ownership(WorkloadOwner owner) {
        return new PipelineActuationOwnership(
                "cluster-a", owner, membership, new ClusterWorkloadClaims(claims, membership), TTL, RENEW,
                nanos::get);
    }

    private static ClusterMembershipGate eligibleGate() {
        ClusterProperties properties = new ClusterProperties();
        properties.setProfile(ClusterProperties.Profile.PRODUCTION_HA);
        ClusterMembershipGate gate = new ClusterMembershipGate(properties);
        gate.observeNodeSession(() -> true);
        gate.install(new ClusterMembership("cluster-a", 7, Set.of("node-a", "node-b", "node-c")));
        gate.canCommit(Set.of("node-a", "node-b"));
        return gate;
    }

    private static final class CountingWriter implements SinkWriter {

        private final AtomicInteger batches = new AtomicInteger();

        @Override
        public CompletionStage<WriteResult> write(List<Envelope> records) {
            batches.incrementAndGet();
            return CompletableFuture.completedFuture(new WriteResult(records.size()));
        }

        @Override
        public void close() {
        }
    }

    /** A store that answers once and is unreachable after that, the way a partitioned member sees it. */
    private static final class UnreachableAfterFirstRead implements WorkloadClaimStore {

        private final WorkloadClaimStore delegate;
        private final AtomicInteger reads = new AtomicInteger();

        private UnreachableAfterFirstRead(WorkloadClaimStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public Optional<WorkloadClaimReading> read(WorkloadClaimKey key) {
            if (reads.incrementAndGet() > 1) {
                throw new IllegalStateException("coordination store unreachable");
            }
            return delegate.read(key);
        }

        @Override
        public WorkloadClaimAttempt acquire(
                WorkloadClaimKey key, WorkloadOwner owner, long topologyRevision, Duration ttl) {
            return delegate.acquire(key, owner, topologyRevision, ttl);
        }

        @Override
        public Optional<WorkloadClaim> renew(WorkloadClaim expected, Duration ttl) {
            return delegate.renew(expected, ttl);
        }

        @Override
        public boolean release(WorkloadClaim expected) {
            return delegate.release(expected);
        }

        @Override
        public Optional<WorkloadClaim> advanceExecution(
                WorkloadClaim expected, long topologyRevision, java.util.Set<String> executionNodeIds) {
            return delegate.advanceExecution(expected, topologyRevision, executionNodeIds);
        }

        @Override
        public Optional<WorkloadClaim> recordExecutionFailure(
                WorkloadClaim expected, boolean afterMemberLoss) {
            return delegate.recordExecutionFailure(expected, afterMemberLoss);
        }
    }
}
