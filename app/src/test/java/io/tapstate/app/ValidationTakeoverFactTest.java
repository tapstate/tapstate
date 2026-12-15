package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationMode;
import io.tapstate.core.validation.ValidationOwner;
import io.tapstate.core.validation.ValidationRunIdentity;
import io.tapstate.core.validation.ValidationRunState;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.ValidationControlStore;
import io.tapstate.spi.store.ValidationReportAdmission;
import io.tapstate.spi.store.ValidationRunHistory;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import java.lang.reflect.Constructor;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Successor recovery hands only the original terminal lookup to the local fact collector. */
class ValidationTakeoverFactTest {
    private static final Instant AT = Instant.parse("2026-12-05T00:00:00Z");

    @Test void aCommittedObsoleteRunHandsItsOriginalHistoryLookupToTheFactCollector() throws Exception {
        try (var f = new Fixture()) {
            f.obsolete(ValidationRunState.RUNNING);
            when(f.control.terminateLostOwner(any())).thenReturn(ValidationControlStore.Mutation.APPLIED);
            f.initialize();
            assertThat(f.reservations.alertFacts()).isSameAs(f.facts);
            var receipt = f.receipt();
            assertThat(receipt.get()).contains(f.terminal);
            verify(f.history).terminal(f.node, f.run);
            assertThat(ReflectionTestUtils.getField(f.selected, "countingGeneration")).isEqualTo(2L);
        }
    }

    @Test void aLostTerminationReplyStillCapturesTheOriginalBeforePropagatingTheFailure() throws Exception {
        try (var f = new Fixture()) {
            f.obsolete(ValidationRunState.RUNNING);
            var uncertain = new TapstateException(ValidationError.READ_FAILED, Map.of("table", "original"), null);
            when(f.control.terminateLostOwner(any())).thenThrow(uncertain);
            assertThatThrownBy(f::initialize).isSameAs(uncertain);
            assertThat(f.receipt().get()).contains(f.terminal);
            verify(f.history).terminal(f.node, f.run);
        }
    }

    @Test void anAlreadyFailedOriginalCanBeObservedAfterAnIdempotentTermination() throws Exception {
        try (var f = new Fixture()) {
            f.obsolete(ValidationRunState.FAILED);
            when(f.control.terminateLostOwner(any())).thenReturn(ValidationControlStore.Mutation.ALREADY_APPLIED);
            f.initialize();
            assertThat(f.receipt().get()).contains(f.terminal);
        }
    }

    @Test void aCompletedObsoleteRunDoesNotProduceANewFailureFact() throws Exception {
        try (var f = new Fixture()) {
            f.obsolete(ValidationRunState.COMPLETED);
            when(f.control.terminateLostOwner(any())).thenReturn(ValidationControlStore.Mutation.APPLIED);
            f.initialize();
            verifyNoInteractions(f.facts);
        }
    }

    @Test void staleTerminationRefusesTheOwnerWithoutOfferingUnconfirmedEvidence() throws Exception {
        try (var f = new Fixture()) {
            f.obsolete(ValidationRunState.RUNNING);
            when(f.control.terminateLostOwner(any())).thenReturn(ValidationControlStore.Mutation.STALE);
            assertThatThrownBy(f::initialize).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.args()).containsEntry("field", "owner.obsoleteRun"));
            verifyNoInteractions(f.facts);
        }
    }

    @Test void takeoverHistoryLookupRechecksCurrentLocalNodeAuthority() throws Exception {
        try (var f = new Fixture()) {
            f.obsolete(ValidationRunState.RUNNING);
            when(f.control.terminateLostOwner(any())).thenReturn(ValidationControlStore.Mutation.APPLIED);
            f.initialize();
            var receipt = f.receipt();
            when(f.configuration.loadValidationAccess(eq("flow"), eq(f.scope), eq(f.cache), any()))
                    .thenAnswer(call -> {
                        when(f.membership.businessEligible()).thenReturn(false);
                        ((Runnable) call.getArgument(3)).run();
                        throw new AssertionError("A stale node cannot read a replacement terminal");
                    });
            assertThatThrownBy(receipt::get).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.args()).containsEntry("field", "owner.nodeNotAuthorized"));
        }
    }

    @Test void anAssemblyWithoutAlertCollectionStillCompletesOriginalOwnerRecovery() throws Exception {
        try (var f = new Fixture(false)) {
            f.obsolete(ValidationRunState.FAILED);
            when(f.control.terminateLostOwner(any())).thenReturn(ValidationControlStore.Mutation.APPLIED);
            f.initialize();
            assertThat(f.reservations.alertFacts()).isNull();
            assertThat(ReflectionTestUtils.getField(f.selected, "countingGeneration")).isEqualTo(2L);
            verifyNoInteractions(f.facts);
        }
    }

    @Test void manualCountRecoveryUsesTheFullOriginalHistoryForTheDisplacedRun() throws Exception {
        try (var f = new Fixture()) {
            f.obsolete(ValidationRunState.RUNNING);
            var countAccess = mock(MongoConfigurationDomain.ValidationAccess.class);
            var countControl = mock(ValidationControlStore.class);
            when(countAccess.observeClosedCountLedger(f.successor)).thenReturn(Optional.empty());
            when(countAccess.countPermissionsCurrent(f.successor)).thenReturn(true);
            when(countAccess.countHandles()).thenReturn(Optional.of(new MongoConfigurationDomain.ValidationAccess.CountHandles(
                    mock(io.tapstate.spi.store.ValidationReports.class), mock(ValidationReportAdmission.class), countControl)));
            ReflectionTestUtils.setField(f.selected, "countAccess", countAccess);
            when(countControl.snapshot(f.successor)).thenReturn(
                    new ValidationControlStore.Snapshot(f.successor, f.former, 1, false, false, 1,
                            List.of(new ValidationControlStore.Status(f.run, ValidationRunState.RUNNING, false))),
                    new ValidationControlStore.Snapshot(f.successor, f.successor, 1, true, false, 0, List.of()));
            when(f.control.terminateLostOwner(any())).thenReturn(ValidationControlStore.Mutation.APPLIED);
            ReflectionTestUtils.invokeMethod(f.reservations, "initializeOwner", f.pipeline, f.selected, true, ValidationOwnerRouter.ManualStart.NONE);
            assertThat(f.receipt().get()).contains(f.terminal);
            verify(f.control).terminateLostOwner(new ValidationControlStore.LostOwner(f.successor, f.run, f.run.report()));
        }
    }

    private static final class Fixture implements AutoCloseable {
        final HazelcastInstance member = mock(HazelcastInstance.class);
        final MongoConfigurationDomain configuration = mock(MongoConfigurationDomain.class);
        final MongoCacheDomain cache = mock(MongoCacheDomain.class);
        final CacheBusinessScope scope = new CacheBusinessScope("cluster", 1, "cache");
        final ClusterMembershipGate membership = mock(ClusterMembershipGate.class);
        final NativeValidationAlertFacts facts = mock(NativeValidationAlertFacts.class);
        final ValidationControlStore control = mock(ValidationControlStore.class);
        final ValidationRunHistory history = mock(ValidationRunHistory.class);
        final MongoConfigurationDomain.ValidationAccess access = mock(MongoConfigurationDomain.ValidationAccess.class);
        final WorkloadClaimFence node = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                new WorkloadOwner("node", "boot"), 1, 0, 1);
        final ValidationOwner former = new ValidationOwner("cluster", "flow", "old-node", "old-boot", 1, 1, 1);
        final ValidationOwner successor = new ValidationOwner("cluster", "flow", "node", "boot", 2, 1, 1);
        final ValidationReportAdmission.Task task = new ValidationReportAdmission.Task("cluster", "flow", "task", UUID.randomUUID());
        final ValidationRunIdentity identity = new ValidationRunIdentity(former, "task", "original", ValidationMode.FULL, "spec", 1, "rules");
        final ValidationReportAdmission.Start original = new ValidationReportAdmission.Start(task, 1, 1, "command", identity);
        final ValidationControlStore.Run run = new ValidationControlStore.Run(identity, 1, original);
        final ValidationControlStore.Status terminal = new ValidationControlStore.Status(run, ValidationRunState.FAILED, true, AT);
        final ValidationOwnerTimers timers = new ValidationOwnerTimers();
        final NativeValidationOwnerReservations reservations;
        final Object pipeline;
        final Object selected;

        Fixture() throws Exception { this(true); }

        Fixture(boolean withFacts) throws Exception {
            when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>());
            when(membership.businessEligible()).thenReturn(true);
            var deadlines = mock(ScheduledThreadPoolExecutor.class);
            timers.deadlines.shutdownNow();
            ReflectionTestUtils.setField(timers, "deadlines", deadlines);
            when(deadlines.scheduleWithFixedDelay(any(), anyLong(), anyLong(), any())).thenReturn(mock(ScheduledFuture.class));
            reservations = new NativeValidationOwnerReservations(member, configuration, cache, scope, () -> node, membership,
                    mock(ValidationMemberResources.Member.class), mock(ValidationMemberResources.class), timers, () -> {},
                    Duration.ofSeconds(30), Duration.ofSeconds(5), (saved, spec) -> NativeValidationOwnerReservations.StartupGate.ready(),
                    withFacts ? facts : null);
            Class<?> localType = Class.forName("io.tapstate.app.NativeValidationOwnerReservations$Pipeline");
            Constructor<?> local = localType.getDeclaredConstructor(String.class);
            local.setAccessible(true);
            pipeline = local.newInstance("flow");
            ReflectionTestUtils.setField(pipeline, "access", access);
            Class<?> ownerType = Class.forName("io.tapstate.app.NativeValidationOwnerReservations$Owner");
            selected = mock(ownerType);
            var lease = mock(ValidationOwnerLease.class);
            when(lease.owner()).thenReturn(successor);
            ReflectionTestUtils.setField(selected, "lease", lease);
            when(access.control()).thenReturn(control);
            when(access.closeObsoletePermissions(successor, 20)).thenReturn(true);
            when(access.history()).thenReturn(history);
            when(configuration.loadValidationAccess(eq("flow"), eq(scope), eq(cache), any())).thenReturn(access);
            when(history.terminal(node, run)).thenReturn(Optional.of(terminal));
        }

        void obsolete(ValidationRunState state) {
            var active = new ValidationControlStore.Status(run, state, false, state.terminal() ? AT : null);
            when(control.snapshot(successor)).thenReturn(
                    new ValidationControlStore.Snapshot(successor, former, 1, false, false, 1, List.of(active)),
                    new ValidationControlStore.Snapshot(successor, successor, 1, true, false, 0, List.of()));
        }

        void initialize() { ReflectionTestUtils.invokeMethod(reservations, "initializeOwner", pipeline, selected, false, ValidationOwnerRouter.ManualStart.NONE); }
        Supplier<Optional<ValidationControlStore.Status>> receipt() {
            @SuppressWarnings("unchecked")
            ArgumentCaptor<Supplier<Optional<ValidationControlStore.Status>>> receipt = ArgumentCaptor.forClass(Supplier.class);
            verify(facts).takeover(eq(run.admission().task()), receipt.capture());
            return receipt.getValue();
        }
        @Override public void close() { reservations.close(); timers.close(); }
    }
}
