package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.ClusterMembership;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.WorkloadClaim;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimStore;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ScopedPipelineActuationOwnershipTest {
    @Test void settledStopReleasesOnlyTheExactTenureAndANewStartAcquiresANewGeneration() {
        var owner = ownership();
        var original = WorkloadClaimFence.from(owner.permit(FIRST).claim());
        try (var pass = owner.enterPass(FIRST)) {
            var wrong = new WorkloadClaimFence(original.key(), original.owner(), original.claimGeneration() + 1,
                    original.executionGeneration(), original.topologyRevision());
            assertThat(pass.relinquishStopped(FIRST, wrong)).isNull();
            assertThat(raw.read(KEY).orElseThrow().leased()).isTrue();
            assertThat(pass.relinquishStopped(FIRST, original).status()).isEqualTo(PipelineActuationOwnership.StopReleaseStatus.CONFIRMED);
        }
        assertThat(raw.read(KEY).orElseThrow().leased()).isFalse();
        assertThat(owner.finishStoppedRelease(FIRST.pipelineId())).isTrue();
        var next = owner.permit(FIRST);
        assertThat(next.granted()).isTrue();
        assertThat(next.claim().claimGeneration()).isGreaterThan(original.claimGeneration());
    }

    @Test void naturalExpiryAloneDoesNotProveThatThisProcessReleasedAStoppedPipeline() {
        var owner = ownership();
        var original = WorkloadClaimFence.from(owner.permit(FIRST).claim());
        raw.elapse(TTL.plusMillis(1));
        try (var pass = owner.enterPass(FIRST)) {
            assertThat(pass.relinquishStopped(FIRST, original).status())
                    .isEqualTo(PipelineActuationOwnership.StopReleaseStatus.UNPROVEN);
        }
        verify(store, never()).release(any());
    }

    @Test void anAmbiguousStopReleaseNeedsAConfirmedShorterServerDeadlineOnTheOriginalFence() {
        var owner = ownership();
        var original = WorkloadClaimFence.from(owner.permit(FIRST).claim());
        doAnswer(call -> {
            assertThat(raw.release(call.getArgument(0))).isTrue();
            throw new io.tapstate.core.common.TapstateException(io.tapstate.spi.store.IoError.STORE_UNAVAILABLE,
                    java.util.Map.of("detail", "unknown release"), null);
        }).when(store).release(any());
        PipelineActuationOwnership.StopRelease receipt;
        try (var pass = owner.enterPass(FIRST)) { receipt = pass.relinquishStopped(FIRST, original); }
        assertThat(receipt.status()).isEqualTo(PipelineActuationOwnership.StopReleaseStatus.PENDING);
        assertThat(owner.finishStoppedRelease(FIRST.pipelineId())).isTrue();
        assertThat(receipt.status()).isEqualTo(PipelineActuationOwnership.StopReleaseStatus.CONFIRMED);
        verify(store, times(1)).release(any());
    }

    @Test void anUnknownStopReleaseIsReadBackWithoutReleasingASuccessor() {
        var owner = ownership();
        var original = WorkloadClaimFence.from(owner.permit(FIRST).claim());
        doAnswer(call -> {
            assertThat(raw.release(call.getArgument(0))).isTrue();
            throw new io.tapstate.core.common.TapstateException(io.tapstate.spi.store.IoError.STORE_UNAVAILABLE, java.util.Map.of("detail", "unknown release"), null);
        }).when(store).release(any());
        try (var pass = owner.enterPass(FIRST)) {
            assertThat(pass.relinquishStopped(FIRST, original).status()).isEqualTo(PipelineActuationOwnership.StopReleaseStatus.PENDING);
        }
        var peer = raw.acquire(KEY, new WorkloadOwner("peer", "new-boot"), original.topologyRevision(), TTL).claim();
        assertThat(owner.finishStoppedRelease(FIRST.pipelineId())).isTrue();
        verify(store, times(1)).release(any());
        assertThat(raw.read(KEY).orElseThrow().claim()).isEqualTo(peer);
        assertThat(raw.read(KEY).orElseThrow().leased()).isTrue();
    }

    @Test void releasingAStoppedClaimDoesNotHoldTheOwnershipMonitorDuringMongoIO() throws Exception {
        var owner = ownership();
        var other = new PipelineIntentScope(BUSINESS.clusterId(), BUSINESS.bindingVersion(), BUSINESS.cacheIncarnation(), "other", 1);
        var otherKey = new WorkloadClaimKey(BUSINESS.clusterId(), WorkloadClaimType.PIPELINE_ACTUATION, "other");
        doAnswer(call -> raw.acquire(call.<PipelineIntentScope>getArgument(0).equals(FIRST) ? KEY : otherKey,
                call.getArgument(1), call.getArgument(2), call.getArgument(3)))
                .when(store).acquirePipeline(any(), any(), anyLong(), any());
        var original = WorkloadClaimFence.from(owner.permit(FIRST).claim());
        var entered = new java.util.concurrent.CountDownLatch(1);
        var proceed = new java.util.concurrent.CountDownLatch(1);
        doAnswer(call -> {
            entered.countDown();
            if (!proceed.await(5, java.util.concurrent.TimeUnit.SECONDS)) throw new AssertionError("release read was blocked");
            return raw.read(KEY);
        }).when(store).readPipeline(FIRST);
        try (var workers = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var stopping = workers.submit(() -> {
                try (var pass = owner.enterPass(FIRST)) { return pass.relinquishStopped(FIRST, original); }
            });
            try {
                assertThat(entered.await(3, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                var starting = workers.submit(() -> owner.permit(other));
                assertThat(starting.get(1, java.util.concurrent.TimeUnit.SECONDS).granted()).isTrue();
            } finally { proceed.countDown(); }
            assertThat(stopping.get(3, java.util.concurrent.TimeUnit.SECONDS).status())
                    .isEqualTo(PipelineActuationOwnership.StopReleaseStatus.CONFIRMED);
        }
    }

    @Test void aLocalWriterLeaseIsBoundToItsExactRunAndOriginalDeadline() {
        var owner = ownership();
        var tenure = WorkloadClaimFence.from(owner.permit(FIRST).claim());
        var first = owner.beginExecution(FIRST, tenure);
        assertThat(first.allowed()).isTrue();
        assertThat(owner.hasLocalWriterLease(first.fence())).isTrue();

        var second = owner.beginExecution(FIRST, first.claimFence());
        assertThat(second.allowed()).isTrue();
        assertThat(owner.hasLocalWriterLease(first.fence())).isFalse();
        assertThat(owner.hasLocalWriterLease(second.fence())).isTrue();

        nanos.set(TTL.toNanos());
        assertThat(owner.hasLocalWriterLease(second.fence())).isFalse();
    }

    @Test void aBlockedAlertEvaluationDoesNotDelayAnUnrelatedHeldPermit() throws Exception {
        var owner = ownership();
        var other = new PipelineIntentScope(BUSINESS.clusterId(), BUSINESS.bindingVersion(), BUSINESS.cacheIncarnation(), "other", 1);
        var otherKey = new WorkloadClaimKey(BUSINESS.clusterId(), WorkloadClaimType.PIPELINE_ACTUATION, "other");
        doAnswer(call -> raw.acquire(call.<PipelineIntentScope>getArgument(0).pipelineId().equals("orders") ? KEY : otherKey,
                call.getArgument(1), call.getArgument(2), call.getArgument(3)))
                .when(store).acquirePipeline(any(), any(), anyLong(), any());
        var first = WorkloadClaimFence.from(owner.permit(FIRST).claim());
        var second = owner.permit(other).claim();
        org.mockito.Mockito.clearInvocations(store);
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        doAnswer(call -> { entered.countDown(); release.await(); return raw.read(KEY); }).when(store).readPipeline(FIRST);
        try (var workers = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var evaluation = workers.submit(() -> owner.evaluationProof(FIRST, first));
            try {
                assertThat(entered.await(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                var permit = workers.submit(() -> owner.permit(other));
                assertThat(permit.get(1, java.util.concurrent.TimeUnit.SECONDS).claim()).isEqualTo(second);
                assertThat(release.getCount()).isEqualTo(1);
                verify(store, never()).acquirePipeline(any(), any(), anyLong(), any());
                verify(store, never()).renew(any(), any());
                verify(store, never()).advanceExecution(any(), anyLong(), anySet());
                verify(store, never()).readPipeline(other);
            } finally { release.countDown(); }
            evaluation.get(2, java.util.concurrent.TimeUnit.SECONDS).orElseThrow().run();
        }
    }

    @ParameterizedTest @ValueSource(strings = {"claim", "start", "evaluation"})
    void anExecutionAdvanceDoesNotWaitForAProofAndRejectsItsOldReply(String route) throws Exception {
        var owner = ownership();
        var expected = WorkloadClaimFence.from(owner.permit(FIRST).claim());
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        doAnswer(call -> { var reply = raw.read(KEY); entered.countDown(); release.await(); return reply; })
                .when(store).readPipeline(FIRST);
        try (var workers = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var proof = workers.submit(() -> proof(owner, expected, route));
            try {
                assertThat(entered.await(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                var advance = workers.submit(() -> owner.beginExecution(FIRST, expected));
                assertThat(advance.get(1, java.util.concurrent.TimeUnit.SECONDS).allowed()).isTrue();
                assertThat(release.getCount()).isEqualTo(1);
            } finally { release.countDown(); }
            assertThat(proof.get(2, java.util.concurrent.TimeUnit.SECONDS)).isFalse();
        }
    }

    @ParameterizedTest @ValueSource(strings = {"claim", "start", "evaluation"})
    void shutdownDrainsTheActualProofReadAndRefusesLateAndNewProofs(String route) throws Exception {
        var owner = ownership();
        var expected = WorkloadClaimFence.from(owner.permit(FIRST).claim());
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var calls = new AtomicInteger();
        doAnswer(call -> { calls.incrementAndGet(); var reply = raw.read(KEY); entered.countDown(); release.await(); return reply; })
                .when(store).readPipeline(FIRST);
        try (var workers = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var proof = workers.submit(() -> {
                try { return proof(owner, expected, route); }
                catch (TapstateException refused) {
                    assertThat(refused.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED);
                    return false;
                }
            });
            java.util.concurrent.Future<?> drained = null;
            try {
                assertThat(entered.await(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                owner.stopForShutdown();
                drained = workers.submit(() -> owner.awaitStopped(System.nanoTime() + Duration.ofSeconds(5).toNanos()));
                var waiting = drained;
                assertThatThrownBy(() -> waiting.get(100, java.util.concurrent.TimeUnit.MILLISECONDS))
                        .isInstanceOf(java.util.concurrent.TimeoutException.class);
                assertThat(proof(owner, expected, route)).isFalse();
                assertThat(calls).hasValue(1);
            } finally { release.countDown(); }
            assertThat(proof.get(2, java.util.concurrent.TimeUnit.SECONDS)).isFalse();
            drained.get(2, java.util.concurrent.TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest @ValueSource(strings = {"claim", "start", "evaluation"})
    void anInterruptedProofPreservesInterruptionWithoutStoreIo(String route) throws Exception {
        var owner = ownership();
        var expected = WorkloadClaimFence.from(owner.permit(FIRST).claim());
        org.mockito.Mockito.clearInvocations(store);
        try (var worker = java.util.concurrent.Executors.newSingleThreadExecutor()) {
            assertThat(worker.submit(() -> {
                Thread.currentThread().interrupt();
                try { return !proof(owner, expected, route) && Thread.currentThread().isInterrupted(); }
                finally { Thread.interrupted(); }
            }).get(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        }
        verify(store, never()).readPipeline(any());
    }

    private static boolean proof(PipelineActuationOwnership owner, WorkloadClaimFence expected, String route) {
        return switch (route) {
            case "claim" -> owner.proveClaim(FIRST, expected);
            case "start" -> owner.proveStartClaim(FIRST, expected);
            case "evaluation" -> owner.evaluationProof(FIRST, expected).isPresent();
            default -> throw new AssertionError(route);
        };
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void anUnrelatedFreshProofDoesNotWaitForAnotherPipelinesStoreRead(boolean starting) throws Exception {
        var owner = ownership();
        var other = new PipelineIntentScope(BUSINESS.clusterId(), BUSINESS.bindingVersion(), BUSINESS.cacheIncarnation(), "other", 1);
        var otherKey = new WorkloadClaimKey(BUSINESS.clusterId(), WorkloadClaimType.PIPELINE_ACTUATION, "other");
        doAnswer(call -> {
            var scope = call.getArgument(0, PipelineIntentScope.class);
            return raw.acquire(scope.pipelineId().equals("orders") ? KEY : otherKey,
                    call.getArgument(1), call.getArgument(2), call.getArgument(3));
        }).when(store).acquirePipeline(any(), any(), anyLong(), any());
        var first = WorkloadClaimFence.from(owner.permit(FIRST).claim());
        var second = WorkloadClaimFence.from(owner.permit(other).claim());
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        doAnswer(call -> {
            if (call.getArgument(0).equals(FIRST)) { entered.countDown(); release.await(); return raw.read(KEY); }
            return raw.read(otherKey);
        }).when(store).readPipeline(any());
        try (var readers = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var blocked = readers.submit(() -> starting ? owner.proveStartClaim(FIRST, first) : owner.proveClaim(FIRST, first));
            try {
                assertThat(entered.await(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                var independent = readers.submit(() -> starting ? owner.proveStartClaim(other, second) : owner.proveClaim(other, second));
                assertThat(independent.get(1, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                assertThat(release.getCount()).isEqualTo(1);
            } finally { release.countDown(); }
            assertThat(blocked.get(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        }
    }
    @Test void evaluationProofIsPureAndExpiresWithoutAnotherStoreRead() {
        var owner=ownership();var permit=owner.permit(FIRST);var expected=WorkloadClaimFence.from(permit.claim());
        var guard=owner.evaluationProof(FIRST,expected).orElseThrow();int before=reads.get();
        guard.run();guard.run();assertThat(reads).hasValue(before);
        nanos.addAndGet(TTL.toNanos());
        assertThatThrownBy(guard::run).isInstanceOf(TapstateException.class);assertThat(reads).hasValue(before);
    }
    @Test void evaluationProofNeverOutlivesTenSecondsEvenWhenTheOriginalLeaseIsLonger(){
        var owner=ownership();var permit=owner.permit(FIRST);var guard=owner.evaluationProof(FIRST,WorkloadClaimFence.from(permit.claim())).orElseThrow();
        int before=reads.get();nanos.set(Duration.ofSeconds(10).toNanos()-1);guard.run();
        nanos.incrementAndGet();assertThatThrownBy(guard::run).isInstanceOf(TapstateException.class);assertThat(reads).hasValue(before);
    }
    @Test void anExecutionAdvanceInvalidatesTheCapturedPureEvaluationProof() {
        var owner=ownership();var permit=owner.permit(FIRST);var expected=WorkloadClaimFence.from(permit.claim());
        var guard=owner.evaluationProof(FIRST,expected).orElseThrow();
        owner.beginExecution(FIRST,expected);int before=reads.get();
        assertThatThrownBy(guard::run).isInstanceOf(TapstateException.class);assertThat(reads).hasValue(before);
    }
    private static final CacheBusinessScope BUSINESS = new CacheBusinessScope("cluster-a", 3, "cache-a");
    private static final PipelineIntentScope FIRST = scope(1);
    private static final Duration TTL = Duration.ofSeconds(30);
    private static final Duration RENEW = Duration.ofSeconds(10);
    private static final WorkloadOwner OWNER = new WorkloadOwner("node-a", "boot-a");
    private static final WorkloadClaimKey KEY = new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders");
    private final InMemoryWorkloadClaimStore raw = new InMemoryWorkloadClaimStore();
    private final WorkloadClaimStore store = mock(WorkloadClaimStore.class);
    private final AtomicReference<PipelineIntentScope> current = new AtomicReference<>(FIRST);
    private final AtomicLong nanos = new AtomicLong();
    private final AtomicInteger acquisitions = new AtomicInteger();
    private final AtomicInteger reads = new AtomicInteger();
    private final ClusterMembershipGate membership = eligibleGate();

    private PipelineActuationOwnership ownership() {
        when(store.acquirePipeline(any(), any(), anyLong(), any())).thenAnswer(call -> {
            acquisitions.incrementAndGet();
            if (!call.getArgument(0).equals(current.get())) throw fenced();
            return raw.acquire(KEY, call.getArgument(1), call.getArgument(2), call.getArgument(3));
        });
        when(store.advanceExecution(any(), anyLong(), anySet())).thenAnswer(call ->
                raw.advanceExecution(call.getArgument(0), call.getArgument(1), call.getArgument(2)));
        when(store.renew(any(), any())).thenAnswer(call -> raw.renew(call.getArgument(0), call.getArgument(1)));
        when(store.release(any())).thenAnswer(call -> raw.release(call.getArgument(0)));
        when(store.readPipeline(any())).thenAnswer(call -> {
            reads.incrementAndGet();
            if (!call.getArgument(0).equals(current.get())) throw fenced();
            return raw.read(KEY);
        });
        when(store.read(any())).thenThrow(new AssertionError("a scoped holder must not adopt metadata"));
        when(store.acquire(any(), any(), anyLong(), any())).thenThrow(new AssertionError("a scoped holder must not acquire by id"));
        return PipelineActuationOwnership.scoped(BUSINESS, OWNER, membership,
                new ClusterWorkloadClaims(store, membership), TTL, RENEW, nanos::get);
    }

    @Test void majorityLossDuringScopedRenewalCannotPublishOrReviveTheOriginalExecution() throws Exception {
        var owner=ownership();var permit=owner.permit(FIRST);
        assertThat(owner.beginExecution(FIRST,WorkloadClaimFence.from(permit.claim())).allowed()).isTrue();
        var entered=new java.util.concurrent.CountDownLatch(1);var release=new java.util.concurrent.CountDownLatch(1);
        doAnswer(call->{entered.countDown();
            if(!release.await(3,java.util.concurrent.TimeUnit.SECONDS))throw new AssertionError("renewal was not released");
            return raw.renew(call.getArgument(0),call.getArgument(1));
        }).when(store).renew(any(),any());
        nanos.addAndGet(RENEW.toNanos());
        try(var executor=java.util.concurrent.Executors.newSingleThreadExecutor()) {
            var result=executor.submit(owner::renewDue);
            try {assertThat(entered.await(3,java.util.concurrent.TimeUnit.SECONDS)).isTrue();membership.canCommit(Set.of("node-a"));}
            finally {release.countDown();}
            result.get(3,java.util.concurrent.TimeUnit.SECONDS);
            assertThat(owner.permit(FIRST).granted()).isFalse();
            membership.canCommit(Set.of("node-a","node-b"));
            assertThat(owner.permit(FIRST).granted()).isFalse();
        }finally {release.countDown();owner.stopForShutdown();}
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aRenewalTimeoutRetriesOnlyTheOriginalFenceWithinItsLease(boolean expired) {
        var owner = ownership();
        var permit = owner.permit(FIRST);
        var run = owner.beginExecution(FIRST, WorkloadClaimFence.from(permit.claim()));
        var renewals = new AtomicInteger();
        doAnswer(call -> {
            var expected = call.<WorkloadClaim>getArgument(0);
            assertThat(WorkloadClaimFence.from(expected)).isEqualTo(run.claimFence());
            if (renewals.incrementAndGet() == 1) {
                throw new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "MongoOperationTimeoutException"), null);
            }
            return raw.renew(expected, call.getArgument(1));
        }).when(store).renew(any(), any());

        raw.elapse(RENEW);
        nanos.addAndGet(RENEW.toNanos());
        owner.renewDue();
        assertThat(owner.permit(FIRST).granted()).isFalse();
        assertThat(owner.beginExecution(FIRST, run.claimFence()).allowed()).isFalse();

        var delay = expired ? TTL.minus(RENEW) : Duration.ofSeconds(1);
        raw.elapse(delay);
        nanos.addAndGet(delay.toNanos());
        owner.renewDue();
        if (expired) {
            assertThat(renewals).hasValue(1);
            assertThat(owner.proveExecution(run.fence())).isFalse();
        } else {
            assertThat(renewals).hasValue(1);
            assertThat(owner.permit(FIRST).granted()).isFalse();
            raw.elapse(Duration.ofSeconds(1));
            nanos.addAndGet(Duration.ofSeconds(1).toNanos());
            owner.renewDue();
            assertThat(renewals).hasValue(2);
            assertThat(WorkloadClaimFence.from(owner.permit(FIRST).claim())).isEqualTo(run.claimFence());
        }
        assertThat(acquisitions).hasValue(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"expired", "replacement", "missing", "membership", "shutdown"})
    void anUnchangedConfirmationCannotReviveALostOriginalLeaseOnTheNextAttempt(String loss) {
        var owner = ownership();
        var permit = owner.permit(FIRST);
        var run = owner.beginExecution(FIRST, WorkloadClaimFence.from(permit.claim()));
        var original = raw.read(KEY).orElseThrow().claim();
        var renewals = new AtomicInteger();
        doAnswer(call -> {
            if (renewals.incrementAndGet() == 1)
                throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), new java.util.concurrent.TimeoutException());
            assertThat(WorkloadClaimFence.from(call.<WorkloadClaim>getArgument(0))).isEqualTo(run.claimFence());
            return raw.renew(call.getArgument(0), call.getArgument(1));
        }).when(store).renew(any(), any());
        raw.elapse(RENEW);nanos.addAndGet(RENEW.toNanos());owner.renewDue();
        raw.elapse(Duration.ofSeconds(1));nanos.addAndGet(Duration.ofSeconds(1).toNanos());owner.renewDue();
        assertThat(renewals).hasValue(1);
        assertThat(owner.permit(FIRST).granted()).isFalse();
        switch (loss) {
            case "expired" -> { raw.elapse(TTL);nanos.addAndGet(TTL.toNanos()); }
            case "replacement" -> {
                assertThat(raw.release(original)).isTrue();
                assertThat(raw.acquire(KEY, new WorkloadOwner("node-b", "replacement-boot"), 1, TTL).acquired()).isTrue();
            }
            case "missing" -> {
                doReturn(java.util.Optional.empty()).when(store).renew(any(), any());
                doReturn(java.util.Optional.empty()).when(store).readPipeline(FIRST);
            }
            case "membership" -> membership.canCommit(Set.of("node-a"));
            case "shutdown" -> owner.stopForShutdown();
            default -> throw new AssertionError(loss);
        }
        raw.elapse(Duration.ofSeconds(1));nanos.addAndGet(Duration.ofSeconds(1).toNanos());owner.renewDue();
        assertThat(owner.proveExecution(run.fence())).isFalse();
        assertThat(acquisitions).hasValue(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing", "expired", "replacement", "unavailable"})
    void confirmationRefusalOrRepeatedTimeoutNeverWritesBeyondTheOriginalLease(String result) {
        var owner = ownership();
        var run = owner.beginExecution(FIRST, WorkloadClaimFence.from(owner.permit(FIRST).claim()));
        var original = raw.read(KEY).orElseThrow().claim();
        var renewals = new AtomicInteger();
        doAnswer(call -> {
            renewals.incrementAndGet();
            throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), new java.util.concurrent.TimeoutException());
        }).when(store).renew(any(), any());
        var confirmations = new AtomicInteger();
        doAnswer(call -> {
            confirmations.incrementAndGet();
            return switch (result) {
                case "missing" -> java.util.Optional.empty();
                case "expired" -> { raw.elapse(TTL);yield raw.read(KEY); }
                case "replacement" -> {
                    assertThat(raw.release(original)).isTrue();
                    raw.acquire(KEY, new WorkloadOwner("node-b", "replacement-boot"), 1, TTL);
                    yield raw.read(KEY);
                }
                case "unavailable" -> throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,
                        Map.of(), new java.util.concurrent.TimeoutException());
                default -> throw new AssertionError(result);
            };
        }).when(store).readPipeline(FIRST);
        raw.elapse(RENEW);nanos.addAndGet(RENEW.toNanos());owner.renewDue();
        for (int second = 0; second < TTL.toSeconds() + 1; second++) {
            raw.elapse(Duration.ofSeconds(1));nanos.addAndGet(Duration.ofSeconds(1).toNanos());owner.renewDue();
        }
        assertThat(renewals).hasValue(1);
        if (!result.equals("unavailable")) assertThat(confirmations).hasValue(1);
        int completed = confirmations.get();
        nanos.addAndGet(TTL.toNanos());owner.renewDue();
        assertThat(confirmations).hasValue(completed);
        assertThat(owner.beginExecution(FIRST, run.claimFence()).allowed()).isFalse();
        assertThat(acquisitions).hasValue(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"same", "expired", "unavailable"})
    void startClaimProofRetriesOneTimeoutAndChecksTheReturnedLease(String result) {
        var owner = ownership();
        var expected = WorkloadClaimFence.from(owner.permit(FIRST).claim());
        var attempts = new AtomicInteger();
        doAnswer(call -> {
            if (attempts.incrementAndGet() == 1 || result.equals("unavailable")) {
                throw new TapstateException(IoError.STORE_UNAVAILABLE,
                        Map.of("detail", "MongoOperationTimeoutException"), null);
            }
            if (result.equals("expired")) raw.elapse(TTL);
            return raw.read(KEY);
        }).when(store).readPipeline(FIRST);

        if (result.equals("unavailable")) {
            assertThatThrownBy(() -> owner.proveStartClaim(FIRST, expected))
                    .isInstanceOfSatisfying(TapstateException.class, error ->
                            assertThat(error.code()).isEqualTo(IoError.STORE_UNAVAILABLE));
        } else {
            assertThat(owner.proveStartClaim(FIRST, expected)).isEqualTo(result.equals("same"));
        }
        assertThat(attempts).hasValue(2);
        assertThat(acquisitions).hasValue(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"timeout", "conflict"})
    void aTransientClaimReadIsUnavailableAndTheNextPassUsesTheOriginalClaim(String fault) {
        var owner = ownership();
        var expected = WorkloadClaimFence.from(owner.permit(FIRST).claim());
        var failure = fault.equals("timeout")
                ? new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), new java.util.concurrent.TimeoutException())
                : new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "MongoCommandException code=112"), null);
        doThrow(failure).doAnswer(call -> raw.read(KEY)).when(store).readPipeline(FIRST);

        assertThatThrownBy(() -> owner.proveClaim(FIRST, expected)).isInstanceOfSatisfying(TapstateException.class, error -> {
            assertThat(error.code()).isEqualTo(IoError.STORE_UNAVAILABLE);
            if (fault.equals("timeout")) assertThat(error.getCause()).isSameAs(failure);
            else assertThat(error).isSameAs(failure);
        });
        assertThat(owner.proveClaim(FIRST, expected)).isTrue();
        assertThat(acquisitions).hasValue(1);
    }

    @Test void aJoinDuringRenewalPreservesTheOriginalScopedExecution() {
        var owner=ownership();var permit=owner.permit(FIRST);
        var execution=owner.beginExecution(FIRST,WorkloadClaimFence.from(permit.claim()));
        assertThat(execution.allowed()).isTrue();
        doAnswer(call->{membership.install(new ClusterMembership("cluster-a",8,Set.of("node-a","node-b","node-c","node-d")));
            membership.canCommit(Set.of("node-a","node-b","node-c"));
            return raw.renew(call.getArgument(0),call.getArgument(1));
        }).when(store).renew(any(),any());
        nanos.addAndGet(RENEW.toNanos());var renewed=owner.permit(FIRST);
        assertThat(renewed.granted()).isTrue();
        assertThat(WorkloadClaimFence.from(renewed.claim())).isEqualTo(execution.claimFence());
    }

    @Test void rebaseAndAdvanceShareOneDeadlineThroughTheProductionObservationDecorator() {
        ownership();
        var bounded=mock(io.tapstate.spi.store.DeadlineWorkloadClaimStore.class,org.mockito.AdditionalAnswers.delegatesTo(store));
        var deadlines=new java.util.ArrayList<Long>();
        doAnswer(call->{deadlines.add(call.getArgument(0));((Runnable)call.getArgument(1)).run();return ((java.util.function.Supplier<?>)call.getArgument(2)).get();})
                .when(bounded).withDeadline(anyLong(),any(),any());
        org.mockito.Mockito.doCallRealMethod().when(bounded).withClaimAcquisition(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
        org.mockito.Mockito.doCallRealMethod().when(bounded).withClaimAcquisitionDeadline(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
        var observed=ObservedWorkloadClaims.observe(bounded,(write,failure)->{});
        var owner=PipelineActuationOwnership.scoped(BUSINESS,OWNER,membership,new ClusterWorkloadClaims(observed,membership),TTL,RENEW,nanos::get);
        var permit=owner.permit(FIRST);var run=owner.beginExecution(FIRST,WorkloadClaimFence.from(permit.claim()));
        assertThat(run.allowed()).isTrue();deadlines.clear();
        membership.install(new ClusterMembership("cluster-a",8,Set.of("node-a","node-b","node-c","node-d")));
        membership.canCommit(Set.of("node-a","node-b","node-c"));
        assertThat(owner.beginExecution(FIRST,run.claimFence()).allowed()).isTrue();
        assertThat(deadlines).hasSize(2).containsOnly(deadlines.getFirst());
    }

    @Test void aFirstCommandCanProveOnlyItsExactZeroExecutionClaim() {
        var owner = ownership(); var permit = owner.permit(FIRST);
        var expected = WorkloadClaimFence.from(permit.claim());
        assertThat(expected.executionGeneration()).isZero();
        assertThat(owner.proveClaim(FIRST, expected)).isTrue();
        var advanced = owner.beginExecution(FIRST, expected);
        assertThat(owner.proveClaim(FIRST, expected)).isFalse();
        assertThat(owner.proveClaim(FIRST, advanced.claimFence())).isTrue();
        assertThat(owner.proveClaim(scope(2), advanced.claimFence())).isFalse();
        assertThat(owner.proveClaim(FIRST, new WorkloadClaimFence(KEY, new WorkloadOwner("node-a", "other-boot"),
                expected.claimGeneration(), expected.executionGeneration(), expected.topologyRevision()))).isFalse();
    }
    @Test void aControlCommandSurvivesIntentRetentionAndCannotOverlapAStartOrAnotherControl() {
        var owner = ownership();
        WorkloadClaimFence original;
        try (var control = owner.control(FIRST)) {
            original = control.claim(); owner.retain(Set.of()); control.requireActive();
            assertThat(owner.permit(FIRST).granted()).isFalse();
            assertThat(owner.beginExecution(FIRST, original).allowed()).isFalse();
            assertThatThrownBy(() -> owner.control(FIRST)).isInstanceOf(TapstateException.class);
        }
        assertThat(owner.permit(FIRST).granted()).isTrue();
        assertThat(owner.beginExecution(FIRST, original).allowed()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void stoppedDeletionYieldsOnlyToTheAcquiringWorkerUntilItsPassCloses(boolean duringStoreCall) throws Exception {
        var owner = ownership();
        var deletion = new FutureTask<>(() -> owner.controlForStoppedDelete(FIRST, Duration.ofSeconds(5)));
        var thread = new Thread(deletion, "stopped-delete");
        if (duringStoreCall) {
            doAnswer(call -> {
                thread.start();
                awaitPositionWait(thread, deletion);
                return raw.acquire(KEY, OWNER, call.getArgument(2), TTL);
            }).when(store).acquirePipeline(any(), any(), anyLong(), any());
        }
        try {
            var granted = owner.permit(FIRST);
            assertThat(granted.granted()).isTrue();
            if (!duringStoreCall) thread.start();
            awaitPositionWait(thread, deletion);
            var competing = new FutureTask<>(() -> {
                owner.permit(FIRST);
                return owner.enterPass(FIRST);
            });
            Thread.startVirtualThread(competing);
            assertThatThrownBy(() -> competing.get(3, TimeUnit.SECONDS)).hasCauseInstanceOf(TapstateException.class);
            try (var pass = owner.enterPass(FIRST)) {
                assertThat(pass.relinquishStopped(FIRST, WorkloadClaimFence.from(granted.claim()))).isNull();
                assertThat(deletion.isDone()).isFalse();
            }
            try (var control = deletion.get(3, TimeUnit.SECONDS)) {
                assertThat(control.claim()).isEqualTo(WorkloadClaimFence.from(granted.claim()));
                control.requireActive();
            }
            verify(store, times(1)).acquirePipeline(any(), any(), anyLong(), any());
            try (var next = owner.enterPass(FIRST)) { assertThat(next).isNotNull(); }
        } finally {
            deletion.cancel(true);
            thread.join(5000);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void stoppedDeletionWaitsForAWorkerReusingTheHeldClaim(boolean alreadyWaiting) throws Exception {
        var owner = ownership();
        var original = owner.permit(FIRST);
        var deletion = new FutureTask<>(() -> owner.controlForStoppedDelete(FIRST, Duration.ofSeconds(5)));
        var thread = new Thread(deletion, "stopped-delete");
        try {
            var previous = owner.enterPass(FIRST);
            if (alreadyWaiting) {
                thread.start();
                awaitPositionWait(thread, deletion);
            }
            synchronized (owner) {
                previous.close();
                assertThat(owner.permit(FIRST).claim()).isEqualTo(original.claim());
            }
            if (!alreadyWaiting) thread.start();
            awaitPositionWait(thread, deletion);
            try (var pass = owner.enterPass(FIRST)) {
                assertThat(pass.relinquishStopped(FIRST, WorkloadClaimFence.from(original.claim()))).isNull();
                assertThat(deletion.isDone()).isFalse();
            }
            try (var control = deletion.get(3, TimeUnit.SECONDS)) {
                assertThat(control.claim()).isEqualTo(WorkloadClaimFence.from(original.claim()));
                control.requireActive();
            }
            verify(store, times(1)).acquirePipeline(any(), any(), anyLong(), any());
        } finally {
            deletion.cancel(true);
            thread.join(5000);
        }
    }

    @Test void stoppedDeletionWaitsForAClaimStartedAfterItsReservation() throws Exception {
        var owner = ownership();
        var deletion = new FutureTask<>(() -> owner.controlForStoppedDelete(FIRST, Duration.ofSeconds(5)));
        var thread = new Thread(deletion, "stopped-delete");
        var previous = owner.enterPass(FIRST);
        doAnswer(call -> {
            previous.close();
            // DELETE can now see the acquisition but no active pass.
            assertThatThrownBy(() -> deletion.get(200, TimeUnit.MILLISECONDS))
                    .isInstanceOf(java.util.concurrent.TimeoutException.class);
            return raw.acquire(KEY, OWNER, call.getArgument(2), TTL);
        }).when(store).acquirePipeline(any(), any(), anyLong(), any());
        try {
            thread.start();
            awaitPositionWait(thread, deletion);
            var granted = owner.permit(FIRST);
            try (var pass = owner.enterPass(FIRST)) {
                assertThat(deletion.isDone()).isFalse();
            }
            try (var control = deletion.get(3, TimeUnit.SECONDS)) {
                assertThat(control.claim()).isEqualTo(WorkloadClaimFence.from(granted.claim()));
                control.requireActive();
            }
            verify(store, times(1)).acquirePipeline(any(), any(), anyLong(), any());
        } finally {
            previous.close();
            deletion.cancel(true);
            thread.join(5000);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"immediate", "elapsed", "peer", "unavailable", "displaced"})
    void stoppedDeletionCanAcquireOnceAfterATransientWorkerFailure(String outcome) throws Exception {
        var owner = ownership();
        var deletion = new FutureTask<>(() -> owner.controlForStoppedDelete(FIRST, Duration.ofSeconds(5)));
        var thread = new Thread(deletion, "stopped-delete");
        var timeout = new TapstateException(IoError.STORE_UNAVAILABLE,
                Map.of("detail", "MongoOperationTimeoutException"), null);
        doThrow(timeout).doAnswer(call -> {
            if (outcome.equals("displaced")) throw fenced();
            assertThat(Thread.currentThread()).isSameAs(thread);
            if (outcome.equals("unavailable")) throw timeout;
            return raw.acquire(KEY, OWNER, call.getArgument(2), TTL);
        }).when(store).acquirePipeline(any(), any(), anyLong(), any());
        try {
            try (var previous = owner.enterPass(FIRST)) {
                thread.start();
                awaitPositionWait(thread, deletion);
                assertThat(owner.permit(FIRST).granted()).isFalse();
                assertThat(owner.permit(FIRST).granted()).as("worker probes remain throttled").isFalse();
                if (outcome.equals("displaced")) {
                    nanos.addAndGet(RENEW.toNanos());
                    assertThat(owner.permit(FIRST).granted()).isFalse();
                }
                if (outcome.equals("elapsed") || outcome.equals("displaced")) nanos.addAndGet(RENEW.toNanos());
                if (outcome.equals("peer")) raw.acquire(KEY, new WorkloadOwner("peer", "boot"), 7, TTL);
            }
            if (outcome.equals("peer") || outcome.equals("unavailable") || outcome.equals("displaced")) {
                assertThatThrownBy(() -> deletion.get(3, TimeUnit.SECONDS))
                        .cause().isInstanceOfSatisfying(TapstateException.class, error ->
                                assertThat(error.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
            } else {
                try (var control = deletion.get(3, TimeUnit.SECONDS)) {
                    control.requireActive();
                    assertThat(control.claim().owner()).isEqualTo(OWNER);
                }
            }
            verify(store, times(2)).acquirePipeline(any(), any(), anyLong(), any());
        } finally {
            deletion.cancel(true);
            thread.join(5000);
        }
    }

    @Test void aLateDenialBetweenWaitChecksCannotTurnIntoADeleteAcquisition() throws Exception {
        var owner = ownership();
        var deletion = new FutureTask<>(() -> owner.controlForStoppedDelete(FIRST, Duration.ofSeconds(5)));
        var thread = new Thread(deletion, "stopped-delete");
        doThrow(fenced()).when(store).acquirePipeline(any(), any(), anyLong(), any());
        try {
            try (var previous = owner.enterPass(FIRST)) {
                thread.start();
                awaitPositionWait(thread, deletion);
                assertThat(owner.permit(FIRST).granted()).isFalse();
                nanos.addAndGet(RENEW.toNanos());
            }
            assertThatThrownBy(() -> deletion.get(3, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(TapstateException.class);
            verify(store, times(1)).acquirePipeline(any(), any(), anyLong(), any());
        } finally {
            deletion.cancel(true);
            thread.join(5000);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"timeout", "interrupt", "shutdown", "peer", "denied"})
    void aStoppedDeleteCannotAcquireAgainAfterAnUnsuccessfulHandoff(String reason) throws Exception {
        var owner = ownership();
        var timeout = "timeout".equals(reason) ? Duration.ZERO : Duration.ofSeconds(5);
        var deletion = new FutureTask<>(() -> owner.controlForStoppedDelete(FIRST, timeout));
        var thread = new Thread(deletion, "stopped-delete");
        doAnswer(call -> {
            thread.start();
            if (!"timeout".equals(reason)) awaitPositionWait(thread, deletion);
            switch (reason) {
                case "interrupt" -> thread.interrupt();
                case "shutdown" -> owner.stopForShutdown();
                case "peer" -> raw.acquire(KEY, new WorkloadOwner("peer", "boot"), call.getArgument(2), TTL);
                case "denied" -> throw fenced();
                default -> { }
            }
            if (!"peer".equals(reason)) thread.join(3000);
            return raw.acquire(KEY, OWNER, call.getArgument(2), TTL);
        }).when(store).acquirePipeline(any(), any(), anyLong(), any());
        try {
            var permit = owner.permit(FIRST);
            assertThat(permit.granted()).isEqualTo("timeout".equals(reason) || "interrupt".equals(reason));
            if (permit.granted()) {
                try (var pass = owner.enterPass(FIRST)) { assertThat(pass).isNotNull(); }
            }
            assertThatThrownBy(() -> deletion.get(3, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(TapstateException.class)
                    .satisfies(failure -> assertThat(((TapstateException) failure.getCause()).code())
                            .isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
            verify(store, times(1)).acquirePipeline(any(), any(), anyLong(), any());
            if (!"shutdown".equals(reason)) {
                try (var next = owner.enterPass(FIRST)) { assertThat(next).isNotNull(); }
            }
        } finally {
            deletion.cancel(true);
            thread.join(5000);
        }
    }

    @Test void deletionDoesNotWaitForADifferentGenerationOrChangePositionAdmission() throws Exception {
        var owner = ownership();
        doAnswer(call -> {
            var contender = new FutureTask<>(() -> {
                var otherGeneration = scope(2);
                var timeout = Duration.ofSeconds(5);
                assertThatThrownBy(() -> owner.controlForStoppedDelete(otherGeneration, timeout))
                        .isInstanceOf(TapstateException.class);
                assertThatThrownBy(() -> owner.controlAfterPass(FIRST, false, timeout))
                        .isInstanceOf(TapstateException.class);
                return true;
            });
            Thread.startVirtualThread(contender);
            assertThat(contender.get(3, TimeUnit.SECONDS)).isTrue();
            return raw.acquire(KEY, OWNER, call.getArgument(2), TTL);
        }).when(store).acquirePipeline(any(), any(), anyLong(), any());
        assertThat(owner.permit(FIRST).granted()).isTrue();
        try (var pass = owner.enterPass(FIRST)) { assertThat(pass).isNotNull(); }
        verify(store, times(1)).acquirePipeline(any(), any(), anyLong(), any());
    }

    @Test void aPositionCommandWaitsForTheCurrentPassBeforeProvingItsOriginalClaim() throws Exception {
        var owner = ownership();
        var original = WorkloadClaimFence.from(owner.permit(FIRST).claim());
        var command = new java.util.concurrent.FutureTask<WorkloadClaimFence>(() -> {
            try (var control = owner.controlAfterPass(FIRST, false, Duration.ofSeconds(5))) {
                control.requireActive();
                return control.claim();
            }
        });
        var thread = new Thread(command, "position-command");
        try {
            try (var pass = owner.enterPass(FIRST)) {
                thread.start();
                awaitPositionWait(thread, command);
            }
            assertThat(command.get(5, java.util.concurrent.TimeUnit.SECONDS)).isEqualTo(original);
        } finally {
            if (!command.isDone()) thread.interrupt();
            thread.join(5000);
        }
    }

    @Test void aPositionWaitTimesOutWithoutContactingTheClaimStoreOrLeakingItsReservation() throws Exception {
        var owner = ownership();
        var original = WorkloadClaimFence.from(owner.permit(FIRST).claim());
        int acquired = acquisitions.get(), read = reads.get();
        try (var pass = owner.enterPass(FIRST)) {
            var command = new java.util.concurrent.FutureTask<>(() ->
                    owner.controlAfterPass(FIRST, false, Duration.ZERO));
            var thread = new Thread(command, "position-timeout");
            thread.start();
            try {
                assertThatThrownBy(() -> command.get(5, java.util.concurrent.TimeUnit.SECONDS))
                        .hasCauseInstanceOf(TapstateException.class)
                        .satisfies(failure -> assertThat(((TapstateException) failure.getCause()).code())
                                .isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
                assertThat(acquisitions).hasValue(acquired);
                assertThat(reads).hasValue(read);
            } finally {
                if (!command.isDone()) thread.interrupt();
                thread.join(5000);
            }
        }
        try (var control = owner.controlAfterPass(FIRST, false, Duration.ZERO)) {
            assertThat(control.claim()).isEqualTo(original);
            control.requireActive();
        }
    }

    @Test void aWaitingPositionCommandHasPriorityOverTheNextPublishingPass() throws Exception {
        var owner = ownership();
        owner.permit(FIRST);
        var command = new java.util.concurrent.FutureTask<>(() -> owner.controlAfterPass(FIRST, false, Duration.ofSeconds(5)));
        var thread = new Thread(command, "position-priority");
        var pass = owner.enterPass(FIRST);
        try {
            thread.start();
            awaitPositionWait(thread, command);
            synchronized (owner) {
                pass.close();
                assertThatThrownBy(() -> owner.enterPass(FIRST))
                        .as("a new publishing tick cannot overtake the already-waiting position command")
                        .isInstanceOf(TapstateException.class);
            }
            try (var control = command.get(5, java.util.concurrent.TimeUnit.SECONDS)) {
                control.requireActive();
                assertThatThrownBy(() -> owner.enterPass(FIRST)).isInstanceOf(TapstateException.class);
            }
        } finally {
            pass.close();
            if (!command.isDone()) thread.interrupt();
            thread.join(5000);
        }
        try (var next = owner.enterPass(FIRST)) { assertThat(next).isNotNull(); }
    }

    @Test void aPositionWaitRechecksMembershipBeforeAcquiringControl() throws Exception {
        var owner = ownership();
        owner.permit(FIRST);
        int acquired = acquisitions.get();
        var command = new java.util.concurrent.FutureTask<>(() -> owner.controlAfterPass(FIRST, false, Duration.ofSeconds(5)));
        var thread = new Thread(command, "position-membership");
        var pass = owner.enterPass(FIRST);
        try {
            thread.start();
            awaitPositionWait(thread, command);
            assertThat(membership.canCommit(Set.of("node-a"))).isFalse();
            pass.close();
            assertThatThrownBy(() -> command.get(5, java.util.concurrent.TimeUnit.SECONDS))
                    .hasCauseInstanceOf(TapstateException.class);
            assertThat(acquisitions).hasValue(acquired);
        } finally {
            pass.close();
            if (!command.isDone()) thread.interrupt();
            thread.join(5000);
        }
    }

    @Test void aPositionCommandNeverWaitsForItsOwnConvergencePass() {
        var owner = ownership();
        owner.permit(FIRST);
        try (var pass = owner.enterPass(FIRST)) {
            assertThatThrownBy(() -> owner.controlAfterPass(FIRST, false, Duration.ofSeconds(5)))
                    .isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> owner.control(FIRST)).isInstanceOf(TapstateException.class);
        }
        try (var control = owner.control(FIRST)) { control.requireActive(); }
    }

    @Test void aPositionCommandDoesNotRetryARefusedDurableAdmission() {
        var owner = ownership();
        var original = fenced();
        doThrow(original).when(store).acquirePipeline(any(), any(), anyLong(), any());
        assertThatThrownBy(() -> owner.controlAfterPass(FIRST, false, Duration.ofSeconds(5)))
                .isInstanceOfSatisfying(TapstateException.class,
                        refused -> assertThat(refused.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        verify(store, times(1)).acquirePipeline(any(), any(), anyLong(), any());
        try (var pass = owner.enterPass(FIRST)) {
            assertThat(pass).isNotNull();
        }
    }

    @Test void anInterruptedPositionWaitKeepsTheInterruptAndReleasesItsReservation() throws Exception {
        var owner = ownership();
        owner.permit(FIRST);
        var command = new java.util.concurrent.FutureTask<>(() -> {
            try (var ignored = owner.controlAfterPass(FIRST, false, Duration.ofSeconds(5))) {
                throw new AssertionError("the interrupted command must not acquire control");
            } catch (TapstateException refused) {
                assertThat(refused.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED);
                return Thread.currentThread().isInterrupted();
            }
        });
        var thread = new Thread(command, "position-interrupt");
        try (var pass = owner.enterPass(FIRST)) {
            thread.start();
            awaitPositionWait(thread, command);
            thread.interrupt();
            assertThat(command.get(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        } finally {
            if (!command.isDone()) thread.interrupt();
            thread.join(5000);
        }
        try (var pass = owner.enterPass(FIRST)) { assertThat(pass).isNotNull(); }
    }

    @Test void stoppedInspectionKeepsControlAcrossWriterRetirement() throws Exception {
        var owner = ownership();
        var start = owner.permit(FIRST);
        var run = owner.beginExecution(FIRST, WorkloadClaimFence.from(start.claim()));
        var released = new java.util.concurrent.CountDownLatch(1);
        var competing = new java.util.concurrent.CountDownLatch(1);
        doAnswer(call -> {
            boolean result = raw.release(call.getArgument(0));
            released.countDown();
            if (!competing.await(3, java.util.concurrent.TimeUnit.SECONDS)) throw new AssertionError("no competing pass");
            return result;
        }).when(store).release(any());
        try (var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
                var command = owner.controlAfterPass(FIRST, false, Duration.ZERO)) {
            var attempt = executor.submit(() -> {
                if (!released.await(3, java.util.concurrent.TimeUnit.SECONDS)) throw new AssertionError("writer still held");
                competing.countDown();
                return owner.permit(FIRST);
            });
            try (var next = command.replaceWriterTenure()) {
                assertThat(attempt.get(3, java.util.concurrent.TimeUnit.SECONDS).granted()).isFalse();
                assertThat(next.claim().claimGeneration()).isGreaterThan(run.claimFence().claimGeneration());
                assertThat(next.claim().executionGeneration()).isEqualTo(run.claimFence().executionGeneration());
                next.requireActive();
                assertThat(next.ownsLastExecution()).isFalse();
                assertThatThrownBy(next::replaceWriterTenure).isInstanceOf(TapstateException.class);
                assertThatThrownBy(() -> owner.enterPass(FIRST)).isInstanceOf(TapstateException.class);
            }
        }
        assertThat(owner.permit(FIRST).granted()).isTrue();
    }

    @Test void endingTheExactActuationTenureKeepsTheLocalControlBarrierUntilClose() {
        var owner=ownership();var permit=owner.permit(FIRST);
        var run=owner.beginExecution(FIRST,WorkloadClaimFence.from(permit.claim()));
        var original=raw.read(KEY).orElseThrow().claim();
        try(var control=owner.control(FIRST)) {
            assertThat(control.claim()).isEqualTo(run.claimFence());
            assertThat(control.ownsLastExecution()).isTrue();
            assertThat(raw.read(KEY).orElseThrow().leased()).isTrue();
            control.endTenure();control.requireHeld();
            var ended=raw.read(KEY).orElseThrow();
            assertThat(ended.leased()).isFalse();
            assertThat(WorkloadClaimFence.from(ended.claim())).isEqualTo(run.claimFence());
            assertThat(ended.claim().contextExecutionGeneration()).isEqualTo(original.contextExecutionGeneration());
            assertThat(ended.claim().executionNodeIds()).isEqualTo(original.executionNodeIds());
            assertThat(owner.permit(FIRST).granted()).isFalse();
            assertThat(owner.beginExecution(FIRST,run.claimFence()).allowed()).isFalse();
            assertThatThrownBy(() -> owner.control(FIRST)).isInstanceOf(TapstateException.class);
            control.endTenure();assertThat(raw.read(KEY).orElseThrow().claim()).isEqualTo(ended.claim());
            raw.elapse(RENEW);nanos.addAndGet(RENEW.toNanos());owner.renewDue();
            control.requireHeld();verify(store,never()).renew(any(),any());
            assertThat(raw.read(KEY).orElseThrow().claim()).isEqualTo(ended.claim());
        }
        var next=owner.permit(FIRST);
        assertThat(next.granted()).isTrue();assertThat(next.claim().claimGeneration()).isEqualTo(original.claimGeneration()+1);
        assertThat(next.claim().executionGeneration()).isEqualTo(original.executionGeneration());
        assertThat(next.claim().executionNodeIds()).isEqualTo(original.executionNodeIds());
        try (var inspection = owner.control(FIRST)) {
            assertThat(inspection.ownsLastExecution()).isFalse();
        }
        assertThat(owner.beginExecution(FIRST,WorkloadClaimFence.from(next.claim())).allowed()).isTrue();
        assertThat(raw.read(KEY).orElseThrow().claim().executionGeneration()).isEqualTo(original.executionGeneration()+1);
        verify(store,never()).read(any());verify(store,never()).acquire(any(),any(),anyLong(),any());
    }

    @ParameterizedTest @ValueSource(booleans={false,true})
    void anEndedOriginalTupleCanBeHeldWithoutAcquiringAnotherTenure(boolean foreign) {
        var original=raw.acquire(KEY,foreign?new WorkloadOwner("old-node","old-boot"):OWNER,1,TTL).claim();
        assertThat(raw.release(original)).isTrue();var ended=raw.read(KEY).orElseThrow().claim();
        var owner=ownership();int before=acquisitions.get();
        try(var control=owner.retiredControl(FIRST,WorkloadClaimFence.from(ended))) {
            control.requireHeld();control.endTenure();owner.renewDue();owner.retain(Set.of());
            assertThat(control.claim()).isEqualTo(WorkloadClaimFence.from(ended));
            assertThat(raw.read(KEY).orElseThrow().claim()).isEqualTo(ended);
            assertThat(owner.permit(FIRST).granted()).isFalse();
            assertThat(owner.beginExecution(FIRST,control.claim()).allowed()).isFalse();
            assertThatThrownBy(control::requireActive).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> owner.enterPass(FIRST)).isInstanceOf(TapstateException.class);
            assertThat(acquisitions).hasValue(before);
            verify(store,never()).acquirePipeline(any(),any(),anyLong(),any());
            verify(store,never()).release(any());verify(store,never()).renew(any(),any());
            verify(store,never()).advanceExecution(any(),anyLong(),anySet());
        }
        assertThat(owner.permit(FIRST).claim().claimGeneration()).isEqualTo(ended.claimGeneration()+1);
    }

    @ParameterizedTest @ValueSource(strings={"live","scope","business","fence","type","resource","missing","member","control","pass","read-failed","unscoped"})
    void anUnknownOrLiveTupleCannotBecomeARetiredLocalBarrier(String fault) throws Exception {
        var original=raw.acquire(KEY,OWNER,1,TTL).claim();
        if(!fault.equals("live"))assertThat(raw.release(original)).isTrue();
        var owner=ownership();var selected=FIRST;var expected=WorkloadClaimFence.from(original);
        AutoCloseable existing=null;
        try {
            switch(fault) {
                case "scope" -> selected=scope(2);
                case "business" -> selected=new PipelineIntentScope("other-cluster",3,"cache-a","orders",1);
                case "fence" -> expected=new WorkloadClaimFence(KEY,OWNER,2,0,1);
                case "type" -> expected=new WorkloadClaimFence(new WorkloadClaimKey("cluster-a",WorkloadClaimType.CAPTURE,"orders"),OWNER,1,0,1);
                case "resource" -> expected=new WorkloadClaimFence(new WorkloadClaimKey("cluster-a",WorkloadClaimType.PIPELINE_ACTUATION,"other"),OWNER,1,0,1);
                case "missing" -> when(store.readPipeline(FIRST)).thenReturn(java.util.Optional.empty());
                case "member" -> membership.canCommit(Set.of("node-a"));
                case "control" -> existing=owner.unpreparedControl(FIRST);
                case "pass" -> existing=owner.enterPass(FIRST);
                case "read-failed" -> doThrow(fenced()).when(store).readPipeline(FIRST);
                case "unscoped" -> owner=PipelineActuationOwnership.single();
                case "live" -> { }
                default -> throw new AssertionError(fault);
            }
            var checkedOwner=owner;var checkedScope=selected;var checkedFence=expected;
            var before=raw.read(KEY).orElseThrow().claim();
            assertThatThrownBy(() -> checkedOwner.retiredControl(checkedScope,checkedFence)).isInstanceOf(TapstateException.class);
            assertThat(raw.read(KEY).orElseThrow().claim()).isEqualTo(before);
            assertThat(acquisitions).hasValue(0);
            verify(store,never()).release(any());verify(store,never()).renew(any(),any());
            if(existing==null && !fault.equals("member")) {
                if(!fault.equals("unscoped"))try(var barrier=owner.unpreparedControl(FIRST)){barrier.requireHeld();}
            }
        } finally {if(existing!=null)existing.close();}
    }

    @Test void holdingAnEndedTupleRemovesOnlyItsMatchingLocalRenewer() {
        var owner=ownership();var original=owner.permit(FIRST).claim();
        assertThat(raw.release(original)).isTrue();var ended=raw.read(KEY).orElseThrow().claim();
        try(var control=owner.retiredControl(FIRST,WorkloadClaimFence.from(ended))) {
            nanos.addAndGet(RENEW.toNanos());owner.renewDue();control.requireHeld();
            assertThat(raw.read(KEY).orElseThrow().claim()).isEqualTo(ended);
            verify(store,never()).renew(any(),any());verify(store,never()).release(any());
            assertThat(acquisitions).hasValue(1);
        }
    }

    @Test void freezingTheOriginalHolderKeepsItsRenewalUntilTheActualDrainEndsItsTenure() {
        var owner=ownership();var permit=owner.permit(FIRST);var original=WorkloadClaimFence.from(permit.claim());
        int readCount=reads.get();int acquireCount=acquisitions.get();
        try(var control=owner.freezeControl(FIRST,original)) {
            control.requireHeld();assertThat(reads).hasValue(readCount);assertThat(acquisitions).hasValue(acquireCount);
            assertThat(owner.permit(FIRST).granted()).isFalse();assertThat(owner.beginExecution(FIRST,original).allowed()).isFalse();
            assertThatThrownBy(() -> owner.enterPass(FIRST)).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> owner.control(FIRST)).isInstanceOf(TapstateException.class);
            raw.elapse(RENEW);nanos.addAndGet(RENEW.toNanos());owner.renewDue();
            verify(store).renew(any(),any());assertThat(raw.read(KEY).orElseThrow().leased()).isTrue();
            control.endTenure();control.requireHeld();assertThat(raw.read(KEY).orElseThrow().leased()).isFalse();
            nanos.addAndGet(RENEW.toNanos());owner.renewDue();verify(store,times(1)).renew(any(),any());
            assertThat(acquisitions).hasValue(acquireCount);
        }
    }

    @Test void aForeignLiveTupleCanOnlyBlockLocalWorkAndCannotReleaseTheActualOwnersLease() {
        var remote=raw.acquire(KEY,new WorkloadOwner("node-b","boot-b"),1,TTL).claim();var owner=ownership();
        try(var control=owner.freezeControl(FIRST,WorkloadClaimFence.from(remote))) {
            control.requireHeld();assertThat(owner.permit(FIRST).granted()).isFalse();
            assertThatThrownBy(control::endTenure).isInstanceOf(TapstateException.class);
            assertThatThrownBy(control::requireActive).isInstanceOf(TapstateException.class);
            owner.renewDue();assertThat(raw.read(KEY).orElseThrow().claim()).isEqualTo(remote);
            assertThat(acquisitions).hasValue(0);verify(store,never()).release(any());verify(store,never()).renew(any(),any());
        }
        try(var pass=owner.enterPass(FIRST)){assertThat(pass).isNotNull();}
    }

    @Test void anInFlightLocalPassRefusesAFreezeWithoutTouchingItsClaim() {
        var owner=ownership();var original=owner.permit(FIRST).claim();
        try(var pass=owner.enterPass(FIRST)) {
            var before=raw.read(KEY).orElseThrow().claim();int readCount=reads.get();int acquired=acquisitions.get();
            assertThatThrownBy(() -> owner.freezeControl(FIRST,WorkloadClaimFence.from(original))).isInstanceOf(TapstateException.class);
            assertThat(raw.read(KEY).orElseThrow().claim()).isEqualTo(before);
            assertThat(reads).hasValue(readCount);assertThat(acquisitions).hasValue(acquired);verify(store,never()).release(any());
        }
    }

    @Test void anEndedSuccessorCannotReplaceADifferentLocallyHeldTuple() {
        var owner=ownership();var original=owner.permit(FIRST).claim();
        assertThat(raw.release(original)).isTrue();
        var successor=raw.acquire(KEY,new WorkloadOwner("other-node","other-boot"),1,TTL).claim();
        assertThat(raw.release(successor)).isTrue();var ended=raw.read(KEY).orElseThrow().claim();
        assertThatThrownBy(() -> owner.retiredControl(FIRST,WorkloadClaimFence.from(ended))).isInstanceOf(TapstateException.class);
        assertThat(raw.read(KEY).orElseThrow().claim()).isEqualTo(ended);
        assertThat(acquisitions).hasValue(1);verify(store,never()).release(any());
        try(var control=owner.unpreparedControl(FIRST)){control.requireHeld();}
    }

    @Test void anExpiredExactTenureCanEndAfterTheRenewerHasDroppedItsLocalHolder() {
        var owner=ownership();
        try(var control=owner.control(FIRST)) {
            var original=raw.read(KEY).orElseThrow().claim();
            raw.elapse(TTL);nanos.addAndGet(TTL.toNanos());owner.renewDue();
            assertThat(raw.read(KEY).orElseThrow().leased()).isFalse();
            control.endTenure();control.requireHeld();
            assertThat(raw.read(KEY).orElseThrow().claim()).isEqualTo(original);
            int readCount=reads.get();control.endTenure();assertThat(reads).hasValue(readCount);
            verify(store,never()).release(any());
            assertThat(owner.permit(FIRST).granted()).isFalse();
        }
        assertThat(owner.permit(FIRST).claim().claimGeneration()).isEqualTo(2);
    }

    @ParameterizedTest @ValueSource(strings={"scope-changed","later-owner","missing-scoped-claim","closed-control","unprepared","business-lost","release-refused","release-failed"})
    void endingATenureCannotAdoptUnknownOrChangedAuthority(String fault) {
        var owner=ownership();
        var control=fault.equals("unprepared")?owner.unpreparedControl(FIRST):owner.control(FIRST);
        try(control) {
            switch(fault) {
                case "scope-changed" -> current.set(scope(2));
                case "later-owner" -> {
                    assertThat(raw.release(raw.read(KEY).orElseThrow().claim())).isTrue();
                    assertThat(raw.acquire(KEY,new WorkloadOwner("node-b","boot-b"),7,TTL).acquired()).isTrue();
                }
                case "missing-scoped-claim" -> when(store.readPipeline(FIRST)).thenReturn(java.util.Optional.empty());
                case "closed-control" -> control.close();
                case "business-lost" -> membership.canCommit(Set.of("node-a"));
                case "release-refused" -> doReturn(false).when(store).release(any());
                case "release-failed" -> doThrow(fenced()).when(store).release(any());
                case "unprepared" -> { }
                default -> throw new AssertionError(fault);
            }
            var before=raw.read(KEY).map(io.tapstate.spi.store.WorkloadClaimReading::claim);
            assertThatThrownBy(control::endTenure).isInstanceOf(TapstateException.class);
            assertThat(raw.read(KEY).map(io.tapstate.spi.store.WorkloadClaimReading::claim)).isEqualTo(before);
            if(!fault.startsWith("release-"))verify(store,never()).release(any());
            verify(store,never()).read(any());verify(store,never()).acquire(any(),any(),anyLong(),any());
            if(fault.equals("later-owner"))assertThat(raw.read(KEY).orElseThrow().claim().owner()).isEqualTo(new WorkloadOwner("node-b","boot-b"));
        }
    }

    @Test void aLostReleaseResponseResumesTheAlreadyEndedExactTenureWithoutAnotherWrite() {
        assertUnknownEndTenureResult(true);
    }

    @Test void aFailedPostreleaseReadResumesTheAlreadyEndedExactTenureWithoutAnotherWrite() {
        assertUnknownEndTenureResult(false);
    }

    private void assertUnknownEndTenureResult(boolean loseReleaseResponse) {
        var owner=ownership();var permit=owner.permit(FIRST);
        var run=owner.beginExecution(FIRST,WorkloadClaimFence.from(permit.claim()));
        var original=raw.read(KEY).orElseThrow().claim();
        var committed=new java.util.concurrent.atomic.AtomicBoolean();var failedRead=new java.util.concurrent.atomic.AtomicBoolean();
        var failure=fenced();var releases=new AtomicInteger();
        doAnswer(call -> {
            releases.incrementAndGet();assertThat(raw.release(call.getArgument(0))).isTrue();committed.set(true);
            if(loseReleaseResponse)throw failure;return true;
        }).when(store).release(any());
        doAnswer(call -> {
            reads.incrementAndGet();if(!call.getArgument(0).equals(current.get()))throw fenced();
            if(!loseReleaseResponse && committed.get() && failedRead.compareAndSet(false,true))throw failure;
            return raw.read(KEY);
        }).when(store).readPipeline(FIRST);
        try(var control=owner.control(FIRST)) {
            assertThatThrownBy(control::endTenure).isSameAs(failure);control.requireHeld();
            var ended=raw.read(KEY).orElseThrow();assertThat(ended.leased()).isFalse();
            var expected=new io.tapstate.spi.store.WorkloadClaim(original.key(),original.owner(),original.claimGeneration(),original.executionGeneration(),
                    original.topologyRevision(),ended.claim().leaseUntil(),original.contextExecutionGeneration(),original.executionClaimGeneration(),
                    original.executionNodeIds(),original.failureClaimGeneration(),original.failureAfterMemberLoss());
            assertThat(ended.claim()).isEqualTo(expected);assertThat(control.claim()).isEqualTo(run.claimFence());
            assertThat(owner.permit(FIRST).granted()).isFalse();assertThat(owner.beginExecution(FIRST,run.claimFence()).allowed()).isFalse();
            assertThatThrownBy(() -> owner.control(FIRST)).isInstanceOf(TapstateException.class);
            control.endTenure();control.requireHeld();control.endTenure();
            assertThat(raw.read(KEY).orElseThrow().claim()).isEqualTo(ended.claim());assertThat(releases).hasValue(1);
            verify(store,times(1)).release(any());verify(store,never()).read(any());
        }
        var next=owner.permit(FIRST);assertThat(next.granted()).isTrue();
        assertThat(next.claim().claimGeneration()).isEqualTo(original.claimGeneration()+1);
        assertThat(next.claim().executionGeneration()).isEqualTo(original.executionGeneration());
        assertThat(next.claim().contextExecutionGeneration()).isEqualTo(original.contextExecutionGeneration());
        assertThat(next.claim().executionNodeIds()).isEqualTo(original.executionNodeIds());
        assertThat(releases).hasValue(1);verify(store,never()).acquire(any(),any(),anyLong(),any());
    }

    @Test void completedPositionReleaseToleratesTheRenewerAlreadyDroppingItsClaim() {
        var owner = ownership();
        try (var control = owner.control(FIRST)) {
            raw.release(raw.read(KEY).orElseThrow().claim());
            nanos.addAndGet(RENEW.toNanos()); owner.renewDue();
            control.released(); control.requireHeld();
        }
        assertThat(owner.permit(FIRST).claim().claimGeneration()).isEqualTo(2);
    }

    @Test void aScopedPermitAdvancesOnlyItsOriginalClaimAndReturnsItsExactRunIdentity() {
        var owner = ownership();
        var permit = owner.permit(FIRST);
        assertThat(permit.granted()).isTrue();
        assertThat(owner.permit(FIRST).claim()).isEqualTo(permit.claim());
        var run = owner.beginExecution(FIRST, WorkloadClaimFence.from(permit.claim()));
        assertThat(run.allowed()).isTrue();
        assertThat(run.fence().scope()).isEqualTo(FIRST);
        assertThat(run.fence().ownerBootId()).isEqualTo(OWNER.bootId());
        assertThat(run.claimFence()).isEqualTo(WorkloadClaimFence.from(raw.read(KEY).orElseThrow().claim()));
        assertThat(owner.proveExecution(run.fence())).isTrue();
        assertThat(owner.beginExecution(FIRST, WorkloadClaimFence.from(permit.claim())).allowed()).isFalse();
        assertThat(acquisitions).hasValue(1);
        verify(store, never()).read(any());
        verify(store, never()).acquire(any(), any(), anyLong(), any());
    }

    @Test void idOnlyAndUncoordinatedEntriesCannotAdmitAScopedRun() {
        var owner = ownership();
        assertThat(owner.permit("orders").granted()).isFalse();
        assertThat(owner.beginExecution("orders").allowed()).isFalse();
        assertThat(PipelineActuationOwnership.single().permit(FIRST).granted()).isFalse();
        var permit = owner.permit(FIRST);
        var claim = WorkloadClaimFence.from(permit.claim());
        assertThat(owner.beginExecution("orders", claim).allowed()).isFalse();
        var run = owner.beginExecution(FIRST, claim);
        assertThat(PipelineActuationOwnership.single().proveExecution(run.fence())).isFalse();
        var legacy = new PipelineActuationOwnership("cluster-a", OWNER, membership,
                new ClusterWorkloadClaims(store, membership), TTL, RENEW, nanos::get);
        assertThat(legacy.permit(FIRST).granted()).isFalse();
        assertThat(legacy.proveExecution(run.fence())).isFalse();
    }

    @Test void foreignBindingsAndIncarnationsAreRefusedBeforeAnyAcquisition() {
        var owner = ownership();
        for (PipelineIntentScope foreign : Set.of(new PipelineIntentScope("other", 3, "cache-a", "orders", 1),
                new PipelineIntentScope("cluster-a", 4, "cache-a", "orders", 1),
                new PipelineIntentScope("cluster-a", 3, "cache-b", "orders", 1))) {
            assertThat(owner.permit(foreign).granted()).isFalse();
        }
        assertThat(acquisitions).hasValue(0);
    }

    @Test void anUnprovedHigherScopeDoesNotDiscardTheCurrentHolderOrProbeEveryTick() {
        var owner = ownership();
        var first = owner.permit(FIRST);
        assertThat(first.granted()).isTrue();
        assertThat(owner.permit(scope(2)).granted()).isFalse();
        assertThat(owner.permit(scope(2)).granted()).isFalse();
        assertThat(acquisitions).hasValue(2);
        assertThat(owner.beginExecution(FIRST, WorkloadClaimFence.from(first.claim())).allowed()).isTrue();
    }

    @Test void aNewScopeCannotBeAdoptedByAnOldPassWithTheSamePipelineId() {
        var owner = ownership();
        var first = owner.permit(FIRST);
        var old = owner.beginExecution(FIRST, WorkloadClaimFence.from(first.claim()));
        assertThat(raw.release(raw.read(KEY).orElseThrow().claim())).isTrue();
        current.set(scope(2));
        var next = owner.permit(current.get());
        assertThat(next.granted()).isTrue();
        assertThat(next.claim().claimGeneration()).isGreaterThan(old.claimFence().claimGeneration());
        assertThat(owner.permit(FIRST).granted()).isFalse();
        assertThat(owner.beginExecution(FIRST, old.claimFence()).allowed()).isFalse();
        assertThat(owner.beginExecution(FIRST, WorkloadClaimFence.from(next.claim())).allowed()).isFalse();
        assertThat(owner.proveExecution(old.fence())).isFalse();
        var run = owner.beginExecution(current.get(), WorkloadClaimFence.from(next.claim()));
        assertThat(run.allowed()).isTrue();
        owner.startRefusedBeforeItsRun(FIRST, old.claimFence());
        assertThat(owner.proveExecution(run.fence())).isTrue();
    }

    @Test void renewalsRetainTheOriginalClaimRatherThanReacquiringAScope() {
        var owner = ownership();
        var first = owner.permit(FIRST);
        var run = owner.beginExecution(FIRST, WorkloadClaimFence.from(first.claim()));
        raw.elapse(RENEW); nanos.addAndGet(RENEW.toNanos());
        owner.renewDue();
        assertThat(owner.permit(FIRST).claim().executionGeneration()).isEqualTo(run.fence().executionGeneration());
        assertThat(acquisitions).hasValue(1);
        verify(store).renew(any(), any());
    }

    @Test void aScopedSubmissionCannotBorrowANewerTopologyAfterReacquisition() {
        var owner = ownership(); var permit = owner.permit(FIRST);
        var run = owner.beginExecution(FIRST,WorkloadClaimFence.from(permit.claim()));
        membership.install(new ClusterMembership("cluster-a",8,Set.of("node-a","node-b","node-c")));
        membership.canCommit(Set.of("node-a","node-b"));
        raw.acquire(KEY, OWNER, 8, TTL);
        raw.elapse(RENEW); nanos.addAndGet(RENEW.toNanos()); owner.renewDue();
        assertThat(owner.permit(FIRST).granted()).isFalse();
        raw.elapse(RENEW); nanos.addAndGet(RENEW.toNanos());
        var reacquired = owner.permit(FIRST);
        assertThat(reacquired.claim().topologyRevision()).isEqualTo(8);
        assertThat(reacquired.claim().claimGeneration()).isEqualTo(run.claimFence().claimGeneration());
        assertThat(reacquired.claim().executionGeneration()).isEqualTo(run.claimFence().executionGeneration());
        assertThat(owner.proveExecution(run.fence())).isFalse();
    }

    @Test void anotherBootCannotProveTheSameNumericRun() {
        var owner = ownership();
        var first = owner.permit(FIRST);
        var run = owner.beginExecution(FIRST, WorkloadClaimFence.from(first.claim()));
        var wrong = new ExecutionFence("orders", run.fence().claimGeneration(), run.fence().executionGeneration(),
                FIRST, "node-a", "different-boot", run.fence().topologyRevision());
        assertThat(owner.proveExecution(wrong)).isFalse();
        assertThat(reads).hasValue(0);
    }

    @Test void aClaimReplyThatOutlivedItsOwnLeaseCannotAuthorizeSubmission() {
        var owner = ownership();
        var permit = owner.permit(FIRST);
        var run = owner.beginExecution(FIRST, WorkloadClaimFence.from(permit.claim()));
        when(store.readPipeline(FIRST)).thenAnswer(call -> {
            var captured = raw.read(KEY);
            nanos.addAndGet(TTL.plusSeconds(1).toNanos());
            raw.elapse(TTL.plusSeconds(1));
            return captured;
        });
        assertThat(owner.proveExecution(run.fence())).isFalse();
    }

    @Test void losingBusinessEligibilityDuringTheProofReadCannotAuthorizeSubmission() {
        var owner = ownership();
        var permit = owner.permit(FIRST);
        var run = owner.beginExecution(FIRST, WorkloadClaimFence.from(permit.claim()));
        when(store.readPipeline(FIRST)).thenAnswer(call -> {
            var captured = raw.read(KEY);
            membership.canCommit(Set.of("node-a"));
            return captured;
        });
        assertThat(owner.proveExecution(run.fence())).isFalse();
    }

    @Test void aShutdownDuringTheProofReadCannotAuthorizeSubmission() {
        var owner = ownership();
        var permit = owner.permit(FIRST);
        var run = owner.beginExecution(FIRST, WorkloadClaimFence.from(permit.claim()));
        when(store.readPipeline(FIRST)).thenAnswer(call -> {
            var captured = raw.read(KEY);
            owner.stopForShutdown();
            return captured;
        });
        assertThat(owner.proveExecution(run.fence())).isFalse();
    }

    @Test void anIdOnlyRefusalCannotAlterAScopedRunsAttribution() {
        var owner = ownership();
        var permit = owner.permit(FIRST);
        var run = owner.beginExecution(FIRST, WorkloadClaimFence.from(permit.claim()));
        owner.startRefusedBeforeItsRun("orders");
        owner.startRefusedBeforeItsRun("orders", run.claimFence());
        owner.recordFailure("orders", TTL.toNanos(), TTL.toNanos());
        assertThat(owner.departure("orders", TTL.toNanos())).isEqualTo(PipelineActuationOwnership.Departure.NOBODY_LEFT);
        verify(store, never()).recordExecutionFailure(any(), org.mockito.ArgumentMatchers.anyBoolean());
        owner.startRefusedBeforeItsRun(FIRST, run.claimFence());
        assertThat(owner.departure("orders", TTL.toNanos())).isEqualTo(PipelineActuationOwnership.Departure.START_REFUSED);
    }

    @Test void aProofCannotOutliveAPhysicalScopeReplacementKnownToThisHolder() {
        var owner = ownership();
        var permit = owner.permit(FIRST);
        var old = owner.beginExecution(FIRST, WorkloadClaimFence.from(permit.claim()));
        when(store.readPipeline(FIRST)).thenAnswer(call -> {
            var captured = raw.read(KEY);
            assertThat(raw.release(raw.read(KEY).orElseThrow().claim())).isTrue();
            current.set(scope(2));
            assertThat(owner.permit(current.get()).granted()).isTrue();
            return captured;
        });
        assertThat(owner.proveExecution(old.fence())).isFalse();
        var next = owner.permit(current.get());
        assertThat(owner.beginExecution(current.get(), WorkloadClaimFence.from(next.claim())).allowed()).isTrue();
    }

    @Test void aProofCannotOutliveAnExecutionAdvanceKnownToThisHolder() {
        var owner = ownership();
        var permit = owner.permit(FIRST);
        var old = owner.beginExecution(FIRST, WorkloadClaimFence.from(permit.claim()));
        AtomicReference<PipelineActuationOwnership.Execution> next = new AtomicReference<>();
        when(store.readPipeline(FIRST)).thenAnswer(call -> {
            var captured = raw.read(KEY);
            next.set(owner.beginExecution(FIRST, old.claimFence()));
            assertThat(next.get().allowed()).isTrue();
            return captured;
        });
        assertThat(owner.proveExecution(old.fence())).isFalse();
        assertThat(next.get().fence().executionGeneration()).isGreaterThan(old.fence().executionGeneration());
    }

    @Test void alternatingFailedCandidatesCannotBypassTheProbeInterval() {
        var owner = ownership();
        var permit = owner.permit(FIRST);
        for (int i = 0; i < 3; i++) {
            assertThat(owner.permit(scope(2)).granted()).isFalse();
            assertThat(owner.permit(scope(3)).granted()).isFalse();
        }
        assertThat(acquisitions).hasValue(3);
        var old = owner.beginExecution(FIRST, WorkloadClaimFence.from(permit.claim()));
        assertThat(old.allowed()).isTrue();
        assertThat(raw.release(raw.read(KEY).orElseThrow().claim())).isTrue();
        current.set(scope(4));
        assertThat(owner.permit(current.get()).granted()).as("a newly observed higher candidate gets its first probe").isTrue();
    }

    @Test void aLeaseOnlyRenewalDuringTheProofReadDoesNotInventAnotherRun() {
        var owner = ownership();
        var permit = owner.permit(FIRST);
        var run = owner.beginExecution(FIRST, WorkloadClaimFence.from(permit.claim()));
        when(store.readPipeline(FIRST)).thenAnswer(call -> {
            var captured = raw.read(KEY);
            nanos.addAndGet(RENEW.toNanos()); raw.elapse(RENEW);
            owner.renewDue();
            return captured;
        });
        assertThat(owner.proveExecution(run.fence())).isTrue();
    }

    @Test void aLateProofReadCannotAdoptTheReacquiredHoldersNewTopology() {
        var owner = ownership(); var permit = owner.permit(FIRST);
        var run = owner.beginExecution(FIRST,WorkloadClaimFence.from(permit.claim())); var once = new java.util.concurrent.atomic.AtomicBoolean();
        when(store.readPipeline(FIRST)).thenAnswer(call -> {
            var captured = raw.read(KEY);
            if (once.compareAndSet(false,true)) {
                membership.install(new ClusterMembership("cluster-a",8,Set.of("node-a","node-b","node-c")));
                membership.canCommit(Set.of("node-a","node-b"));
                raw.acquire(KEY, OWNER, 8, TTL);
                raw.elapse(RENEW); nanos.addAndGet(RENEW.toNanos()); owner.renewDue();
                assertThat(owner.permit(FIRST).granted()).isFalse();
                raw.elapse(RENEW); nanos.addAndGet(RENEW.toNanos());
                assertThat(owner.permit(FIRST).claim().topologyRevision()).isEqualTo(8);
            }
            return captured;
        });
        assertThat(owner.proveExecution(run.fence())).isFalse();
    }

    @Test void aScopedExecutionCannotCarryAnotherTopologyOfTheSameNumericRun() {
        var owner = ownership(); var permit = owner.permit(FIRST);
        var run = owner.beginExecution(FIRST,WorkloadClaimFence.from(permit.claim()));
        var changed = new WorkloadClaimFence(KEY,OWNER,run.claimFence().claimGeneration(),run.claimFence().executionGeneration(),8);
        assertThatThrownBy(() -> new PipelineActuationOwnership.Execution(true,run.fence(),8L,changed)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test void aJoinRenewsTheRunningScopedClaimWithoutChangingItsFence() {
        var owner = ownership(); var first = owner.permit(FIRST);
        var run = owner.beginExecution(FIRST, WorkloadClaimFence.from(first.claim()));
        membership.install(new ClusterMembership("cluster-a", 8, Set.of("node-a", "node-b", "node-c")));
        membership.canCommit(Set.of("node-a", "node-b", "node-c"));
        raw.elapse(RENEW); nanos.addAndGet(RENEW.toNanos()); owner.renewDue();
        assertThat(owner.permit(FIRST).granted()).isTrue();
        assertThat(WorkloadClaimFence.from(owner.permit(FIRST).claim())).isEqualTo(run.claimFence());
        assertThat(owner.proveExecution(run.fence())).isTrue();
        assertThat(acquisitions).hasValue(1);
        var next = owner.beginExecution(FIRST, run.claimFence());
        assertThat(next.allowed()).isTrue();
        assertThat(next.claimFence().topologyRevision()).isEqualTo(8);
        assertThat(next.claimFence().claimGeneration()).isEqualTo(run.claimFence().claimGeneration());
        assertThat(next.claimFence().executionGeneration()).isEqualTo(run.claimFence().executionGeneration() + 1);
        assertThat(owner.proveExecution(run.fence())).isFalse();
        assertThat(owner.proveExecution(next.fence())).isTrue();
    }

    @Test void aRunningScopedClaimStillNeedsTheCommittedMajorityToRenew() {
        var owner = ownership(); var first = owner.permit(FIRST);
        owner.beginExecution(FIRST, WorkloadClaimFence.from(first.claim()));
        membership.install(new ClusterMembership("cluster-a", 8, Set.of("node-a", "node-b", "node-c")));
        membership.canCommit(Set.of("node-a"));
        raw.elapse(RENEW); nanos.addAndGet(RENEW.toNanos()); owner.renewDue();
        assertThat(owner.permit(FIRST).granted()).isFalse();
        verify(store, never()).renew(any(), any());
    }

    @Test void aJoinRacingTheExplicitTopologyRebaseCannotSubmitAnExecution() {
        var owner = ownership(); var first = owner.permit(FIRST);
        var run = owner.beginExecution(FIRST, WorkloadClaimFence.from(first.claim()));
        membership.install(new ClusterMembership("cluster-a", 8, Set.of("node-a", "node-b", "node-c")));
        membership.canCommit(Set.of("node-a", "node-b", "node-c"));
        when(store.acquirePipeline(FIRST, OWNER, 8, TTL)).thenAnswer(call -> {
            var rebased = raw.acquire(KEY, OWNER, 8, TTL);
            membership.install(new ClusterMembership("cluster-a", 9, Set.of("node-a", "node-b", "node-c", "node-d")));
            membership.canCommit(Set.of("node-a", "node-b", "node-c", "node-d"));
            return rebased;
        });
        assertThat(owner.beginExecution(FIRST, run.claimFence()).allowed()).isFalse();
        assertThat(raw.read(KEY).orElseThrow().claim().executionGeneration()).isEqualTo(run.fence().executionGeneration());
        assertThat(owner.proveExecution(run.fence())).isFalse();
    }

    @Test void aTopologyRebaseCannotAdoptANewTenureAfterTheOriginalLeaseExpires() {
        var owner = ownership(); var first = owner.permit(FIRST);
        var run = owner.beginExecution(FIRST, WorkloadClaimFence.from(first.claim()));
        membership.install(new ClusterMembership("cluster-a", 8, Set.of("node-a", "node-b", "node-c")));
        membership.canCommit(Set.of("node-a", "node-b", "node-c"));
        raw.elapse(TTL);
        assertThat(owner.beginExecution(FIRST, run.claimFence()).allowed()).isFalse();
        assertThat(raw.read(KEY).orElseThrow().claim().executionGeneration()).isEqualTo(run.fence().executionGeneration());
    }

    @Test void aLaggedMembershipCannotRebaseTheDurableClaimBackwards() {
        var owner = ownership(); var first = owner.permit(FIRST);
        var run = owner.beginExecution(FIRST, WorkloadClaimFence.from(first.claim()));
        membership.install(new ClusterMembership("cluster-a", 6, Set.of("node-a", "node-b", "node-c")));
        membership.canCommit(Set.of("node-a", "node-b", "node-c"));
        assertThat(owner.beginExecution(FIRST, run.claimFence()).allowed()).isFalse();
        assertThat(WorkloadClaimFence.from(raw.read(KEY).orElseThrow().claim())).isEqualTo(run.claimFence());
        assertThat(acquisitions).hasValue(1);
    }

    @Test void aScopedExecutionCannotCarryAnotherClaimsOwner() {
        var owner = ownership();
        var permit = owner.permit(FIRST);
        var run = owner.beginExecution(FIRST, WorkloadClaimFence.from(permit.claim()));
        var wrong = new WorkloadClaimFence(KEY, new WorkloadOwner("node-b", "boot-b"),
                run.claimFence().claimGeneration(), run.claimFence().executionGeneration(), 7);
        assertThatThrownBy(() -> new PipelineActuationOwnership.Execution(true, run.fence(), 7L, wrong))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static void awaitPositionWait(Thread thread, java.util.concurrent.FutureTask<?> command) throws Exception {
        long started = System.nanoTime();
        while (!command.isDone() && thread.getState() != Thread.State.TIMED_WAITING
                && System.nanoTime() - started < Duration.ofSeconds(5).toNanos()) Thread.yield();
        if (command.isDone()) {
            try {
                Object result = command.get();
                if (result instanceof AutoCloseable resource) resource.close();
            } catch (java.util.concurrent.ExecutionException failed) {
                throw new AssertionError("the position command failed before the local pass returned", failed.getCause());
            }
            throw new AssertionError("the position command entered before the local pass returned");
        }
        assertThat(thread.getState()).as("the command reached its bounded wait while the pass remains held")
                .isEqualTo(Thread.State.TIMED_WAITING);
    }

    private static PipelineIntentScope scope(long generation) {
        return new PipelineIntentScope("cluster-a", 3, "cache-a", "orders", generation);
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

    private static TapstateException fenced() {
        return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
    }
}
