package io.tapstate.app;

import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.control.core.PipelineViewService;
import io.tapstate.control.core.SourceProjectionService;
import io.tapstate.core.common.TapstateException;
import java.time.Clock;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.Mockito.*;

class HostedMcpAdmissionTest {
    @ParameterizedTest
    @EnumSource(value = StorageRoot.Phase.class, names = {"SETUP_REQUIRED", "CACHE_UNAVAILABLE", "AUTH_READY"})
    void distinguishesSetupFromUnavailableStorage(StorageRoot.Phase phase) {
        var root = mock(StorageRoot.class, RETURNS_DEEP_STUBS);
        when(root.phase()).thenReturn(phase);
        when(root.runtime().business()).thenReturn(Optional.empty());
        var reads = new HostedMcpRuntimeConfiguration().hostedMcpReadAccess(root);

        var failure = catchThrowable(() -> reads.execute("user", "cluster", ControlOperations.SOURCE_LIST, 0, 50));

        assertThat(failure).isInstanceOfSatisfying(TapstateException.class, exception -> {
            var expected = phase == StorageRoot.Phase.SETUP_REQUIRED
                    ? ControlError.STORAGE_SETUP_REQUIRED : ControlError.STORAGE_UNAVAILABLE;
            assertThat(exception.code()).isEqualTo(expected);
            assertThat(exception.args()).isEmpty();
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void activeChildRefusesReadsAfterLeaseOrMembershipLoss(boolean loseMembership) {
        var root = mock(StorageRoot.class, RETURNS_DEEP_STUBS);
        var bound = mock(StorageRuntime.Bound.class);
        var storage = mock(NativeMemberStorage.class);
        var membership = mock(ClusterMembershipGate.class);
        var sources = mock(SourceProjectionService.class);
        when(sources.list()).thenReturn(List.of());
        when(storage.nodeActive()).thenReturn(true);
        when(membership.businessEligible()).thenReturn(true);
        try (var child = new GenericApplicationContext()) {
            child.registerBean(ClusterMembershipGate.class, () -> membership);
            child.registerBean(SourceProjectionService.class, () -> sources);
            child.registerBean(PipelineViewService.class, () -> mock(PipelineViewService.class));
            child.registerBean(PipelineDraftService.class, () -> mock(PipelineDraftService.class));
            child.registerBean(AuditGate.class, () -> new AuditGate(record -> { }, Clock.systemUTC()));
            child.refresh();
            var business = new NativeBusinessContext(root, bound, child);
            ReflectionTestUtils.setField(business, "context", child);
            ReflectionTestUtils.setField(business, "memberStorage", storage);
            var active = (AtomicBoolean) ReflectionTestUtils.getField(business, "active");
            active.set(true);
            business.hostedMcpRead("user", "cluster", ControlOperations.SOURCE_LIST, 0, 50);
            verify(sources).list();
            clearInvocations(sources, bound);

            if (loseMembership) when(membership.businessEligible()).thenReturn(false);
            else when(storage.nodeActive()).thenReturn(false);
            var failure = catchThrowable(() -> business.hostedMcpRead(
                    "user", "cluster", ControlOperations.SOURCE_LIST, 0, 50));
            assertThat(active).isTrue();
            assertThat(child.isActive()).isTrue();
            assertThat(failure).isInstanceOf(TapstateException.class);
            assertThat(((TapstateException) failure).code()).isEqualTo(ControlError.STORAGE_UNAVAILABLE);
            verifyNoInteractions(sources, bound);
        }
    }
}
