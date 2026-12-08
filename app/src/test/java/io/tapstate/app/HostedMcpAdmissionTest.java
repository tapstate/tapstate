package io.tapstate.app;

import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.control.core.PipelineViewService;
import io.tapstate.control.core.SourceProjectionService;
import io.tapstate.core.common.TapstateException;
import io.tapstate.hostedmcp.HostedMcpCredentialVerifier;
import io.tapstate.hostedmcp.HostedMcpSourceProfiles;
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
        var access = new HostedMcpRuntimeConfiguration().hostedMcpAccess(root, HostedMcpSourceProfiles.empty());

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
            business.hostedMcpCall(READ_REQUEST, ControlOperations.SOURCE_LIST, Map.of(),
                    HostedMcpSourceProfiles.empty(), Clock.systemUTC());
            verify(sources).list();
            clearInvocations(sources, bound);

            if (loseMembership) {
                when(membership.businessEligible()).thenReturn(false);
            } else {
                when(storage.nodeActive()).thenReturn(false);
            }
            var failure = catchThrowable(() -> business.hostedMcpCall(
                    READ_REQUEST, ControlOperations.SOURCE_LIST, Map.of(),
                    HostedMcpSourceProfiles.empty(), Clock.systemUTC()));
            assertThat(active).isTrue();
            assertThat(child.isActive()).isTrue();
            assertThat(failure).isInstanceOf(TapstateException.class);
            assertThat(((TapstateException) failure).code()).isEqualTo(ControlError.STORAGE_UNAVAILABLE);
            verifyNoInteractions(sources, bound);
        }
    }

    @Test
    void hostedMcpPropertiesBindsProfilesWithoutExposingSecretsInStrings() {
        var profile = new HostedMcpProperties.SourceProfile();
        profile.setConnector("mysql");
        profile.setDescription("Pilot orders");
        profile.setConfig(Map.of("host", "internal-secret-host", "password", "super-secret-password"));
        var properties = new HostedMcpProperties();
        properties.setEnabled(true);
        properties.setSourceProfiles(Map.of("pilot-mysql", profile));

        HostedMcpSourceProfiles resolved = properties.toSourceProfiles();
        assertThat(resolved.find("pilot-mysql")).isPresent().get().satisfies(entry -> {
            assertThat(entry.connector()).isEqualTo("mysql");
            assertThat(entry.toString()).doesNotContain("internal-secret-host", "super-secret-password");
        });
        assertThat(properties.toString()).doesNotContain("internal-secret-host", "super-secret-password");
        assertThat(profile.toString()).doesNotContain("internal-secret-host", "super-secret-password");
        assertThat(resolved.toString()).doesNotContain("internal-secret-host", "super-secret-password");
        assertThat(resolved.summaries().toString()).doesNotContain("internal-secret-host", "super-secret-password");

        var emptyProperties = new HostedMcpProperties();
        emptyProperties.setSourceProfiles(null);
        assertThat(emptyProperties.isEnabled()).isFalse();
        assertThat(emptyProperties.getSourceProfiles()).isEmpty();
        assertThat(emptyProperties.toSourceProfiles().isEmpty()).isTrue();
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
