package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.app.ValidationOwnerRouter.Request;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.engine.validation.ValidationLocalBudget;
import io.tapstate.spi.store.*;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

import static io.tapstate.app.ValidationOwnerRouter.Outcome.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class NativeValidationOwnerReservationsTest {
    @Test void capacityRefusalReleasesMetadataAndOnlyTheOriginalCanCancelTheRetry() {
        try (var f = new Fixture()) {
            var request = f.first;
            try (var held = f.resources.reserve(new ValidationLocalBudget.Amount(1024, 1, 0, 0), 2)) {
                assertThat(f.owners.reserve(request, true).outcome()).isEqualTo(CAPACITY);
                assertThat(f.resources.snapshot().metadataFrames()).isZero();
                assertThat(f.owners.pending(request, f.owner, false)).isEmpty();
            }
            var accepted = f.reserve(request);
            assertThat(f.reserve(request)).isEqualTo(accepted);
            var conflict = new Request("flow", "task", request.taskGeneration(), 1, 1, "FULL", request.command(), "different");
            assertThat(f.owners.reserve(conflict, true).reasonCode()).isEqualTo(ValidationError.INVALID_CONTRACT.code());
            assertThat(f.owners.pending(conflict, f.owner, true)).isEmpty();
            assertThat(f.owners.reserve(f.request(1), true).outcome()).isEqualTo(CAPACITY);
            assertThat(f.owners.pending(request, f.owner, false)).contains(new NativeValidationOwnerReservations.Pending(false, false));
            var stopped = new NativeValidationOwnerReservations.Pending(true, true);
            assertThat(f.owners.pending(request, f.owner, true)).contains(stopped);
            assertThat(f.owners.pending(request, f.owner, false)).contains(stopped);
            assertThat(f.resources.snapshot().processors()).isZero();
        }
    }

    @Test void onlyAnActivatedSuccessorOfTheSameTaskGenerationAndModeProvesReplacement() {
        try (var f = new Fixture()) {
            f.finishOriginal(true);
            var next = f.request(2);
            var start = f.reserve(next);
            f.whileContended(() -> f.expectUncertain(f.first));
            try (var run = f.owners.take(start)) {
                run.activate(() -> fail("A stale stop reached the successor"));
                try {
                    f.whileContended(() -> {
                        assertThat(f.owners.pending(f.first, f.owner, true)).isEmpty();
                        f.expectUncertain(next);
                        f.expectUncertain(f.request(2));
                        f.expectUncertain(new Request("flow", "other", next.taskGeneration(), 1, 1, "FULL", UUID.randomUUID(), "old"));
                        f.expectUncertain(new Request("flow", "task", UUID.randomUUID(), 1, 1, "FULL", UUID.randomUUID(), "old"));
                        f.expectUncertain(f.request(1, "INCREMENTAL"));
                    });
                    assertThat(run.cancelled).isFalse();
                    assertThat(f.owners.pending(next, f.owner, false)).isEmpty();
                } finally {
                    run.resources().processorsExited();
                    run.releaseAfterKnownTerminal();
                }
            }
        }
    }

    @Test void failedHandoffRestoresTheOriginalAndSuccessfulCompactionKeepsItsReceipt() {
        try (var f = new Fixture()) {
            f.finishOriginal(false);
            var before = f.owners.pending(f.first, f.owner, false).orElseThrow();
            assertThat(before.terminal()).isEqualTo(ValidationRunState.STOPPED);
            assertThat(before.drained()).isTrue();
            var next = f.request(2);
            when(f.config.boundValidationInputs(eq(f.saved.task()), eq(1L), any())).thenReturn(Optional.empty());
            assertThat(f.owners.reserve(next, true).outcome()).isEqualTo(REJECTED);
            assertThat(f.owners.pending(f.first, f.owner, true)).contains(before);
            assertThat(f.owners.pending(next, f.owner, false)).isEmpty();

            f.publishInputs();
            var start = f.reserve(next);
            try (var run = f.owners.take(start)) {
                run.activate(() -> {});
                try {
                    f.whileContended(() -> f.expectUncertain(f.first));
                    assertThat(f.owners.pending(f.first, f.owner, true)).contains(before);
                    run.joinedOriginal(start);
                    f.whileContended(() -> assertThat(f.owners.pending(f.first, f.owner, true)).isEmpty());
                } finally {
                    run.resources().processorsExited();
                    run.releaseAfterKnownTerminal();
                }
            }
        }
    }

    /** One slot forces a choice between reaping a reported run and retaining a reportless receipt. */
    private static final class Fixture implements AutoCloseable {
        final ValidationTaskStore.Inputs inputs = NativeValidationMetadataTest.savedForProbe(
                ValidationMethod.COUNT, true, "fixture", "a".repeat(64)).original();
        ValidationTaskStore.Snapshot saved = inputs.task();
        final Request first = request(1);
        final MongoConfigurationDomain config = mock(MongoConfigurationDomain.class);
        final ValidationTaskStore tasks = mock(ValidationTaskStore.class);
        final ValidationOwnerTimers timers = new ValidationOwnerTimers();
        final ValidationMemberResources process = new ValidationMemberResources();
        final ValidationMemberResources.Member resources = process.bind("cluster", "node", "boot", 4, () -> {});
        final NativeValidationOwnerReservations owners;
        final ValidationOwner owner;

        Fixture() {
            var member = mock(HazelcastInstance.class);
            when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>());
            var membership = mock(ClusterMembershipGate.class);
            when(membership.businessEligible()).thenReturn(true);
            when(membership.committed()).thenReturn(new ClusterMembership("cluster", 1, Set.of("node")));
            var node = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                    new WorkloadOwner("node", "boot"), 1, 0, 1);
            var claim = new WorkloadClaim(ValidationClaims.key("cluster", "flow"), node.owner(), 1, 1, 1,
                    Instant.now().plusSeconds(60), 1, 1, Set.of("node"), 0, false);
            owner = ValidationClaims.owner("flow", claim);
            var access = mock(MongoConfigurationDomain.ValidationAccess.class);
            var generation = UUID.randomUUID();
            when(access.generation()).thenReturn(generation);
            when(config.observeCountValidationGeneration(eq("flow"), any(), any(), any())).thenReturn(generation);
            when(config.prepareCountValidationAccess(eq("flow"), any(), any(), eq(node), eq(1L), any(), any())).thenReturn(access);
            when(access.acquireCountTenure(eq(node), eq(1L), any())).thenReturn(Optional.of(
                    new MongoConfigurationDomain.ValidationAccess.CountTenure(claim, mock(WorkloadClaimStore.class), access)));
            when(access.countPermissionsCurrent(owner)).thenReturn(true);
            when(access.observeClosedCountLedger(owner)).thenReturn(Optional.of(
                    new MongoConfigurationDomain.ValidationAccess.ClosedCountLedger(owner, 0)));
            when(config.validationTasks(any())).thenReturn(tasks);
            publishInputs();
            owners = new NativeValidationOwnerReservations(member, config, mock(MongoCacheDomain.class),
                    new CacheBusinessScope("cluster", 1, "cache"), () -> node, membership,
                    resources, process, timers, () -> {},
                    Duration.ofMinutes(1), Duration.ofSeconds(30), 1, 1);
        }

        void publishInputs() {
            when(tasks.read("flow", "task")).thenReturn(Optional.of(saved));
            var current = new ValidationTaskStore.Inputs(saved, 1, inputs.canonicalResources());
            when(config.boundValidationInputs(eq(saved.task()), eq(1L), any())).thenReturn(Optional.of(
                    new MongoConfigurationDomain.BoundValidationInputs(current, "target")));
        }

        Request request(long sequence) { return request(sequence, "FULL"); }

        Request request(long sequence, String mode) {
            return new Request("flow", "task", saved.task().generation(), 1, sequence, mode,
                    UUID.randomUUID(), UUID.randomUUID().toString());
        }

        ValidationReportAdmission.Start reserve(Request request) {
            assertThat(owners.reserve(request, true).outcome()).isEqualTo(ACCEPTED);
            return owners.original(request, owner);
        }

        void finishOriginal(boolean reported) {
            var start = reserve(first);
            try (var run = owners.take(start)) {
                run.activate(() -> {});
                run.rememberTerminal(ValidationRunState.STOPPED, true, null, reported, "stop");
                run.resources().processorsExited();
                run.releaseAfterKnownTerminal();
            }
            var closed = new ValidationTaskStore.Permission(start, ValidationTaskStore.Phase.CLOSED);
            saved = new ValidationTaskStore.Snapshot(saved.task(), 1, saved.commandId(), saved.comparison(), saved.settings(),
                    1, saved.schedulingCommandId(), false, new ValidationTaskStore.Mode(2, closed), saved.incremental());
            publishInputs();
        }

        void whileContended(Runnable check) {
            try (var reader = Executors.newSingleThreadExecutor()) {
                assertThat(owners.control("flow", () -> {
                    var result = reader.submit(check);
                    assertThatCode(() -> result.get(5, TimeUnit.SECONDS)).doesNotThrowAnyException();
                })).isTrue();
            }
        }

        void expectUncertain(Request request) {
            assertThatThrownBy(() -> owners.pending(request, owner, true)).isInstanceOfSatisfying(
                    TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(ValidationError.OWNER_NOT_AUTHORIZED));
        }

        @Override public void close() {
            owners.close();
            resources.close();
            timers.close();
            process.close();
        }
    }
}
