package io.tapstate.app;

import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.control.core.PipelineViewService;
import io.tapstate.control.core.SourceProjectionService;
import io.tapstate.core.common.TapstateException;
import io.tapstate.hostedmcp.HostedMcpCredentialVerifier;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class HostedMcpAdmissionTest {
    private static final HostedMcpCredentialVerifier.VerifiedRequest READ_REQUEST =
            new HostedMcpCredentialVerifier.VerifiedRequest(
                    "user", "org", "cluster", "call-1", Set.of("workload:read"),
                    Instant.now().plusSeconds(20));

    @ParameterizedTest
    @EnumSource(value = StorageRoot.Phase.class, names = {"SETUP_REQUIRED", "CACHE_UNAVAILABLE", "AUTH_READY"})
    void distinguishesSetupFromUnavailableStorage(StorageRoot.Phase phase) {
        var root = mock(StorageRoot.class, RETURNS_DEEP_STUBS);
        when(root.phase()).thenReturn(phase);
        when(root.runtime().business()).thenReturn(Optional.empty());
        var access = new HostedMcpRuntimeConfiguration().hostedMcpAccess(root);

        var failure = catchThrowable(() -> access.execute(READ_REQUEST, ControlOperations.SOURCE_LIST, Map.of()));

        assertThat(failure).isInstanceOfSatisfying(TapstateException.class, exception -> {
            var expected = phase == StorageRoot.Phase.SETUP_REQUIRED
                    ? ControlError.STORAGE_SETUP_REQUIRED : ControlError.STORAGE_UNAVAILABLE;
            assertThat(exception.code()).isEqualTo(expected);
            assertThat(exception.args()).isEmpty();
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void activeChildRefusesCallsAfterLeaseOrMembershipLoss(boolean loseMembership) {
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
            business.hostedMcpCall(READ_REQUEST, ControlOperations.SOURCE_LIST, Map.of(), Clock.systemUTC());
            verify(sources).list();
            clearInvocations(sources, bound);

            if (loseMembership) {
                when(membership.businessEligible()).thenReturn(false);
            } else {
                when(storage.nodeActive()).thenReturn(false);
            }
            var failure = catchThrowable(() -> business.hostedMcpCall(
                    READ_REQUEST, ControlOperations.SOURCE_LIST, Map.of(), Clock.systemUTC()));
            assertThat(active).isTrue();
            assertThat(child.isActive()).isTrue();
            assertThat(failure).isInstanceOf(TapstateException.class);
            assertThat(((TapstateException) failure).code()).isEqualTo(ControlError.STORAGE_UNAVAILABLE);
            verifyNoInteractions(sources, bound);
        }
    }

    @Test
    void hostedMcpPropertiesToleratesLegacyProfileBindingsWithoutExposingSecretsInStrings() {
        var profile = new HostedMcpProperties.SourceProfile();
        profile.setConnector("mysql");
        profile.setDescription("Pilot orders");
        profile.setConfig(Map.of("host", "internal-secret-host", "password", "super-secret-password"));
        var properties = new HostedMcpProperties();
        properties.setEnabled(true);
        properties.setSourceProfiles(Map.of("pilot-mysql", profile));

        assertThat(properties.isEnabled()).isTrue();
        assertThat(properties.getSourceProfiles()).containsKey("pilot-mysql");
        assertThat(properties.toString()).doesNotContain("internal-secret-host", "super-secret-password");
        assertThat(profile.toString()).doesNotContain("internal-secret-host", "super-secret-password");

        var emptyProperties = new HostedMcpProperties();
        emptyProperties.setSourceProfiles(null);
        assertThat(emptyProperties.isEnabled()).isFalse();
        assertThat(emptyProperties.getSourceProfiles()).isEmpty();
    }

    @Test
    void hostedMcpWriteExtensionsEnforcesWriteScopeDeadlineAndNarrowAllowlist() {
        var root = mock(StorageRoot.class, RETURNS_DEEP_STUBS);
        when(root.phase()).thenReturn(StorageRoot.Phase.SETUP_REQUIRED);
        when(root.runtime().business()).thenReturn(Optional.empty());
        var dispatcher = mock(org.springframework.beans.factory.ObjectProvider.class);
        var servletContext = mock(org.springframework.beans.factory.ObjectProvider.class);
        Clock fixed = Clock.fixed(Instant.parse("2026-12-09T00:00:00Z"), java.time.ZoneOffset.UTC);
        @SuppressWarnings("unchecked")
        var writeExtensions = new HostedMcpRuntimeConfiguration().hostedMcpWriteExtensions(
                root, dispatcher, servletContext, fixed);

        var readOnly = new HostedMcpCredentialVerifier.VerifiedRequest(
                "user", "org", "cluster", "call-r", Set.of("workload:read"),
                fixed.instant().plusSeconds(20));
        var writeReq = new HostedMcpCredentialVerifier.VerifiedRequest(
                "user", "org", "cluster", "call-w", Set.of("workload:read", "workload:write"),
                fixed.instant().plusSeconds(20));
        var expiredWrite = new HostedMcpCredentialVerifier.VerifiedRequest(
                "user", "org", "cluster", "call-exp", Set.of("workload:read", "workload:write"),
                fixed.instant());

        for (var writeOp : List.of(
                ControlOperations.SOURCE_DISCOVER_SCHEMA,
                ControlOperations.SOURCE_DELETE,
                ControlOperations.PIPELINE_DELETE,
                ControlOperations.PIPELINE_DRAFT_DELETE,
                ControlOperations.PIPELINE_START,
                ControlOperations.PIPELINE_STOP,
                ControlOperations.PIPELINE_PAUSE,
                ControlOperations.PIPELINE_RESUME)) {
            assertThat(catchThrowable(() -> writeExtensions.execute(
                    readOnly, writeOp, Map.of("id", "orders"))))
                    .as(writeOp.id())
                    .isInstanceOfSatisfying(TapstateException.class,
                            err -> assertThat(err.code()).isEqualTo(ControlError.FORBIDDEN));
        }
        assertThat(catchThrowable(() -> writeExtensions.execute(
                writeReq, ControlOperations.ARTIFACT_APPLY, Map.of("drafts", List.of()))))
                .isInstanceOfSatisfying(TapstateException.class,
                        err -> assertThat(err.code()).isEqualTo(ControlError.FORBIDDEN));
        assertThat(catchThrowable(() -> writeExtensions.execute(
                writeReq, ControlOperations.ARTIFACT_DELETE, Map.of("id", "orders"))))
                .isInstanceOfSatisfying(TapstateException.class,
                        err -> assertThat(err.code()).isEqualTo(ControlError.FORBIDDEN));
        assertThat(catchThrowable(() -> writeExtensions.execute(
                expiredWrite, ControlOperations.CONNECTION_TEST, Map.of("id", "orders"))))
                .isInstanceOfSatisfying(TapstateException.class,
                        err -> assertThat(err.code()).isEqualTo(ControlError.UNAUTHENTICATED));
        assertThat(catchThrowable(() -> writeExtensions.execute(
                writeReq, ControlOperations.SOURCE_DISCOVER_SCHEMA, Map.of("id", "orders"))))
                .isInstanceOfSatisfying(TapstateException.class,
                        err -> assertThat(err.code()).isEqualTo(ControlError.STORAGE_SETUP_REQUIRED));

        // Read extensions enforce business availability and servlet availability cleanly.
        var readExtensions = new HostedMcpRuntimeConfiguration().hostedMcpReadExtensions(
                root, dispatcher, servletContext);
        assertThat(catchThrowable(() -> readExtensions.execute(
                readOnly, ControlOperations.CONNECTOR_LIST, Map.of())))
                .isInstanceOfSatisfying(TapstateException.class,
                        err -> assertThat(err.code()).isEqualTo(ControlError.STORAGE_SETUP_REQUIRED));

        var readyRoot = mock(StorageRoot.class, RETURNS_DEEP_STUBS);
        var bound = mock(StorageRuntime.Bound.class);
        var nativeStorage = mock(NativeMemberStorage.class);
        var membership = mock(ClusterMembershipGate.class);
        when(nativeStorage.nodeActive()).thenReturn(true);
        when(membership.businessEligible()).thenReturn(true);
        try (var child = new GenericApplicationContext()) {
            child.registerBean(ClusterMembershipGate.class, () -> membership);
            child.refresh();
            var business = new NativeBusinessContext(readyRoot, bound, child);
            ReflectionTestUtils.setField(business, "context", child);
            ReflectionTestUtils.setField(business, "memberStorage", nativeStorage);
            ((AtomicBoolean) ReflectionTestUtils.getField(business, "active")).set(true);
            when(readyRoot.runtime().business()).thenReturn(Optional.of(business));

            // Missing DispatcherServlet / ServletContext fails closed with STORAGE_UNAVAILABLE.
            var readWithMissingServlet = new HostedMcpRuntimeConfiguration().hostedMcpReadExtensions(
                    readyRoot, dispatcher, servletContext);
            assertThat(catchThrowable(() -> readWithMissingServlet.execute(
                    readOnly, ControlOperations.CONNECTOR_LIST, Map.of())))
                    .isInstanceOfSatisfying(TapstateException.class,
                            err -> assertThat(err.code()).isEqualTo(ControlError.STORAGE_UNAVAILABLE));

            // Non-active business context also fails closed with STORAGE_UNAVAILABLE.
            when(nativeStorage.nodeActive()).thenReturn(false);
            assertThat(catchThrowable(() -> readWithMissingServlet.execute(
                    readOnly, ControlOperations.CONNECTOR_LIST, Map.of())))
                    .isInstanceOfSatisfying(TapstateException.class,
                            err -> assertThat(err.code()).isEqualTo(ControlError.STORAGE_UNAVAILABLE));

            // Present DispatcherServlet + ServletContext dispatches in-process cleanly.
            when(nativeStorage.nodeActive()).thenReturn(true);
            var servlet = mock(org.springframework.web.servlet.DispatcherServlet.class);
            var sc = mock(jakarta.servlet.ServletContext.class);
            when(servlet.getServletConfig()).thenReturn(mock(jakarta.servlet.ServletConfig.class));
            when(dispatcher.getIfAvailable()).thenReturn(servlet);
            when(servletContext.getIfAvailable()).thenReturn(sc);
            var readDispatched = new HostedMcpRuntimeConfiguration().hostedMcpReadExtensions(
                    readyRoot, dispatcher, servletContext);
            var result = readDispatched.execute(readOnly, ControlOperations.CONNECTOR_LIST, Map.of());
            assertThat(result.error()).isFalse();

            var writeDispatched = new HostedMcpRuntimeConfiguration().hostedMcpWriteExtensions(
                    readyRoot, dispatcher, servletContext, fixed);
            var writeResult = writeDispatched.execute(writeReq, ControlOperations.SOURCE_DISCOVER_SCHEMA,
                    Map.of("id", "orders"));
            assertThat(writeResult.error()).isFalse();
        }
    }

    @Test
    void hostedMcpTrustRequiresHttpsCloudSettings() {
        var config = new HostedMcpRuntimeConfiguration();
        var onPrem = CloudRuntimeSettings.resolve(new CloudProperties());
        assertThat(catchThrowable(() -> config.hostedMcpTrust(onPrem)))
                .isInstanceOfSatisfying(TapstateException.class,
                        err -> assertThat(err.code()).isEqualTo(ControlError.MALFORMED_REQUEST));

        var httpProps = new CloudProperties();
        httpProps.setBaseUrl("http://127.0.0.1:8080");
        httpProps.setToken("tok");
        httpProps.setAtlasUri("mongodb://127.0.0.1:27017/cfg");
        httpProps.setClusterId("cluster-1");
        var httpCloud = CloudRuntimeSettings.resolve(httpProps);
        assertThat(catchThrowable(() -> config.hostedMcpTrust(httpCloud)))
                .isInstanceOfSatisfying(TapstateException.class,
                        err -> assertThat(err.code()).isEqualTo(ControlError.MALFORMED_REQUEST));

        var httpsProps = new CloudProperties();
        httpsProps.setBaseUrl("https://cloud.example.test");
        httpsProps.setToken("tok");
        httpsProps.setAtlasUri("mongodb://127.0.0.1:27017/cfg");
        httpsProps.setClusterId("cluster-1");
        var trust = config.hostedMcpTrust(CloudRuntimeSettings.resolve(httpsProps));
        assertThat(trust.clusterId()).isEqualTo("cluster-1");
        assertThat(trust.issuer()).isEqualTo("https://cloud.example.test");
        assertThat(trust.jwksUri().toString()).isEqualTo("https://cloud.example.test/v1/api/jwks.json");

        var upperHttpsProps = new CloudProperties();
        upperHttpsProps.setBaseUrl("HTTPS://cloud.example.test");
        upperHttpsProps.setToken("tok");
        upperHttpsProps.setAtlasUri("mongodb://127.0.0.1:27017/cfg");
        upperHttpsProps.setClusterId("cluster-1");
        var upperTrust = config.hostedMcpTrust(CloudRuntimeSettings.resolve(upperHttpsProps));
        assertThat(upperTrust.clusterId()).isEqualTo("cluster-1");
        assertThat(upperTrust.issuer()).isEqualTo("HTTPS://cloud.example.test");
        assertThat(upperTrust.jwksUri().toString()).isEqualTo("HTTPS://cloud.example.test/v1/api/jwks.json");
    }
}
