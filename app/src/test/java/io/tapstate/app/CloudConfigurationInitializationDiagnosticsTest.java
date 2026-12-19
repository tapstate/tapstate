package io.tapstate.app;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.tapstate.adapters.mongostore.MongoConfigurationBootstrap;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.StoreError;
import io.tapstate.core.alerting.AlarmKey;
import io.tapstate.core.alerting.AlertChannelPolicy;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.StorageSetupScope;
import io.tapstate.spi.store.StorageSetupStateStore;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

class CloudConfigurationInitializationDiagnosticsTest {
    private static final String OPERATION = "a9c7faf0-c2a4-437a-a698-767c515e37ec";

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aSuccessfulBootstrapConfirmsTheOriginalOperationWithoutRepeatingAlertPreparation(boolean creationGranted) {
        var fixture = retainedConfiguration(StorageSetupStateStore.Phase.CONFIG_PREPARED);
        var bridge = fixture.bridge();
        var alertScope = new AlarmKey.Scope("organization", "cluster");
        when(bridge.claimConfiguration(anyString(), anyString())).thenAnswer(call ->
                new CloudSdkBridge.ConfigurationInitialization("cluster", OPERATION, "CLAIMED",
                        call.getArgument(1), creationGranted));
        when(bridge.alertScope()).thenReturn(Optional.of(alertScope));

        try (var domains = mockStatic(MongoConfigurationDomain.class);
             var bootstrap = mockStatic(MongoConfigurationBootstrap.class);
             var initialization = fixture.initialization()) {
            domains.when(() -> MongoConfigurationDomain.openForBusinessStartup(fixture.settings(), "cluster"))
                    .thenThrow(new TapstateException(StoreError.INITIALIZATION_REFUSED, Map.of(), null));
            if (creationGranted) {
                bootstrap.when(() -> MongoConfigurationBootstrap.prepareWithAlerts(fixture.settings(), "cluster",
                        "cloud-cluster", OPERATION, 1, alertScope, AlertChannelPolicy.Deployment.CLOUD_MANAGED))
                        .thenReturn(fixture.domain());
            } else {
                bootstrap.when(() -> MongoConfigurationBootstrap.resume(fixture.settings(), "cluster",
                        "cloud-cluster", OPERATION, 1)).thenReturn(fixture.domain());
            }

            assertThat(initialization.open()).isSameAs(fixture.domain());
            verify(bridge).completeConfiguration(eq(OPERATION), anyString());
            verify(fixture.domain(), never()).resumeInitialAlertStorage(anyString());
        }
    }

    @ParameterizedTest
    @EnumSource(value = StorageSetupStateStore.Phase.class, names = {"CONFIG_PREPARED", "COMPLETE"})
    void retainedConfigurationResumesAlertsBeforeConfirmingAnUnboundSetup(StorageSetupStateStore.Phase phase) {
        var fixture = retainedConfiguration(phase);
        var domain = fixture.domain();
        var bridge = fixture.bridge();
        try (var domains = mockStatic(MongoConfigurationDomain.class);
             var initialization = fixture.initialization()) {
            domains.when(() -> MongoConfigurationDomain.openForBusinessStartup(fixture.settings(), "cluster")).thenReturn(domain);

            assertThat(initialization.open()).isSameAs(domain);

            if (phase == StorageSetupStateStore.Phase.CONFIG_PREPARED) {
                var order = inOrder(domain, bridge);
                order.verify(domain).resumeInitialAlertStorage(OPERATION);
                order.verify(bridge).completeConfiguration(eq(OPERATION), anyString());
            } else {
                verify(domain, never()).resumeInitialAlertStorage(anyString());
                verifyNoInteractions(bridge);
            }
            verify(bridge, never()).claimConfiguration(anyString(), anyString());
        }
    }

    @ParameterizedTest
    @EnumSource(value = StorageSetupStateStore.Phase.class, names = {"CONFIG_PREPARED", "STORAGE_BOUND", "COMPLETE"})
    void alertPreparationFailureOnlyBlocksAnUnboundConfiguration(StorageSetupStateStore.Phase phase) {
        boolean unbound = phase == StorageSetupStateStore.Phase.CONFIG_PREPARED;
        var fixture = retainedConfiguration(phase);
        var domain = fixture.domain();
        var failure = new TapstateException(IoError.STORE_UNAVAILABLE,
                Map.of("detail", "MongoCommandException code=8000", "secret", "parameter-secret-sentinel"), null);
        doThrow(failure).when(domain).resumeInitialAlertStorage(OPERATION);
        try (var logs = new Logs(); var domains = mockStatic(MongoConfigurationDomain.class);
             var initialization = fixture.initialization()) {
            domains.when(() -> MongoConfigurationDomain.openForBusinessStartup(fixture.settings(), "cluster")).thenReturn(domain);

            if (unbound) {
                assertThat(catchThrowable(initialization::open)).isSameAs(failure);
                verify(domain).close();
            } else {
                assertThat(initialization.open()).isSameAs(domain);
                verify(domain, never()).close();
                verify(domain, never()).resumeInitialAlertStorage(anyString());
            }
            verifyNoInteractions(fixture.bridge());
            if (unbound) {
                assertThat(logs.events.list).singleElement().satisfies(event ->
                        assertThat(event.getFormattedMessage()).contains("TS0480001", "MongoCommandException code=8000"));
            } else {
                assertThat(logs.events.list).isEmpty();
            }
            assertSafe(logs);
        }
    }

    private static RetainedConfiguration retainedConfiguration(StorageSetupStateStore.Phase phase) {
        var settings = new MongoConnectionSettings("mongodb://fixture/config", null, Duration.ofSeconds(1));
        var properties = new CloudProperties();
        properties.setBaseUrl("https://cloud.example"); properties.setToken("token-secret-sentinel");
        properties.setClusterId("cluster"); properties.setAtlasUri(settings.uri());
        var bridge = mock(CloudSdkBridge.class);
        var domain = mock(MongoConfigurationDomain.class);
        var setup = mock(StorageSetupStateStore.class);
        var scope = new StorageSetupScope("cluster", "cloud-cluster", OPERATION, 1);
        when(domain.setupStates()).thenReturn(setup);
        when(setup.load()).thenReturn(new StorageSetupStateStore.Status(scope, phase,
                phase == StorageSetupStateStore.Phase.CONFIG_PREPARED ? 0 : 1));
        return new RetainedConfiguration(settings, CloudRuntimeSettings.resolve(properties), bridge, domain);
    }

    private record RetainedConfiguration(MongoConnectionSettings settings, CloudRuntimeSettings cloud,
            CloudSdkBridge bridge, MongoConfigurationDomain domain) {
        CloudConfigurationInitialization initialization() {
            return new CloudConfigurationInitialization(settings, cloud, bridge, BootId.fresh());
        }
    }

    @Test
    void aRejectedAuthenticationKeepsTheCreationGrantForTheNextEntry() {
        assertCreationIsRetried(new TapstateException(IoError.STORE_UNAUTHORIZED, Map.of(), null));
    }

    @Test
    void aTransientDriverFailureKeepsTheCreationGrantForTheNextEntry() {
        assertCreationIsRetried(new TapstateException(IoError.STORE_UNAVAILABLE,
                Map.of("detail", "MongoSocketException code=91"), null));
    }

    @Test
    void anUnreachableStoreKeepsTheCreationGrantForTheNextEntry() {
        assertCreationIsRetried(new TapstateException(StoreError.UNREACHABLE,
                Map.of("target", "cluster0.example.invalid:27017"), null));
    }

    private void assertCreationIsRetried(TapstateException failure) {
        var settings = new MongoConnectionSettings("mongodb://fixture/config", null, Duration.ofSeconds(1));
        var properties = new CloudProperties();
        properties.setBaseUrl("https://cloud.example"); properties.setToken("token-secret-sentinel");
        properties.setClusterId("cluster"); properties.setAtlasUri(settings.uri());
        var cloud = CloudRuntimeSettings.resolve(properties);
        var bridge = mock(CloudSdkBridge.class);
        var alertScope = new io.tapstate.core.alerting.AlarmKey.Scope("organization", "cluster");
        when(bridge.alertScope()).thenReturn(java.util.Optional.of(alertScope));
        when(bridge.claimConfiguration(anyString(), anyString())).thenAnswer(call ->
                new CloudSdkBridge.ConfigurationInitialization("cluster", OPERATION, "CLAIMED", call.getArgument(1), true));
        var created = mock(MongoConfigurationDomain.class);
        var setup = mock(StorageSetupStateStore.class);
        when(created.setupStates()).thenReturn(setup);
        when(setup.load()).thenReturn(new StorageSetupStateStore.Status(
                new StorageSetupScope("cluster", "cloud-cluster", OPERATION, 1),
                StorageSetupStateStore.Phase.CONFIG_PREPARED, 0));
        try (var logs = new Logs(); var domains = mockStatic(MongoConfigurationDomain.class);
                var bootstrap = mockStatic(MongoConfigurationBootstrap.class);
                var initialization = new CloudConfigurationInitialization(settings, cloud, bridge, BootId.fresh())) {
            domains.when(() -> MongoConfigurationDomain.openForBusinessStartup(settings, "cluster"))
                    .thenThrow(new TapstateException(StoreError.INITIALIZATION_REFUSED, Map.of(), null));
            bootstrap.when(() -> MongoConfigurationBootstrap.prepareWithAlerts(settings, "cluster", "cloud-cluster", OPERATION, 1,
                    alertScope, io.tapstate.core.alerting.AlertChannelPolicy.Deployment.CLOUD_MANAGED))
                    .thenThrow(failure).thenReturn(created);
            bootstrap.when(() -> MongoConfigurationBootstrap.resume(settings, "cluster", "cloud-cluster", OPERATION, 1))
                    .thenAnswer(call -> { throw new AssertionError("an unused creation grant must not degrade to resume"); });

            assertThat(catchThrowable(initialization::open)).isSameAs(failure);
            assertThat(initialization.open()).isSameAs(created);

            assertThat(logs.events.list).singleElement().satisfies(event ->
                    assertThat(event.getFormattedMessage()).contains("stage=prepare", failure.code().code(),
                            "creationGranted=true", "creationInvoked=true"));
            assertSafe(logs);
            verify(bridge, times(1)).claimConfiguration(anyString(), anyString());
            verify(bridge, times(1)).completeConfiguration(eq(OPERATION), anyString());
            bootstrap.verify(() -> MongoConfigurationBootstrap.prepareWithAlerts(settings, "cluster", "cloud-cluster", OPERATION, 1,
                    alertScope, io.tapstate.core.alerting.AlertChannelPolicy.Deployment.CLOUD_MANAGED), times(2));
            bootstrap.verify(() -> MongoConfigurationBootstrap.resume(settings, "cluster", "cloud-cluster", OPERATION, 1), never());
        }
    }

    @Test
    void theFirstPreparationFailureRemainsDiagnosableWhenTheNextEntryRetries() {
        var settings = new MongoConnectionSettings("mongodb://fixture/config", null, Duration.ofSeconds(1));
        var properties = new CloudProperties();
        properties.setBaseUrl("https://cloud.example"); properties.setToken("token-secret-sentinel");
        properties.setClusterId("cluster"); properties.setAtlasUri(settings.uri());
        var cloud = CloudRuntimeSettings.resolve(properties);
        var bridge = mock(CloudSdkBridge.class);
        var alertScope = new io.tapstate.core.alerting.AlarmKey.Scope("organization", "cluster");
        when(bridge.alertScope()).thenReturn(java.util.Optional.of(alertScope));
        when(bridge.claimConfiguration(anyString(), anyString())).thenAnswer(call ->
                new CloudSdkBridge.ConfigurationInitialization("cluster", OPERATION, "CLAIMED", call.getArgument(1), true));
        var first = new TapstateException(IoError.STORE_UNAVAILABLE,
                Map.of("detail", "MongoCommandException code=24", "secret", "parameter-secret-sentinel"),
                new IllegalArgumentException("cause-secret-sentinel"));
        var later = new TapstateException(StoreError.INITIALIZATION_REFUSED, Map.of(), null);
        try (var logs = new Logs(); var domains = mockStatic(MongoConfigurationDomain.class);
                var bootstrap = mockStatic(MongoConfigurationBootstrap.class);
                var initialization = new CloudConfigurationInitialization(settings, cloud, bridge, BootId.fresh())) {
            domains.when(() -> MongoConfigurationDomain.openForBusinessStartup(settings, "cluster")).thenThrow(later);
            bootstrap.when(() -> MongoConfigurationBootstrap.prepareWithAlerts(settings, "cluster", "cloud-cluster", OPERATION, 1,
                    alertScope, io.tapstate.core.alerting.AlertChannelPolicy.Deployment.CLOUD_MANAGED)).thenThrow(first).thenThrow(later);
            bootstrap.when(() -> MongoConfigurationBootstrap.resume(settings, "cluster", "cloud-cluster", OPERATION, 1)).thenThrow(later);

            assertThat(catchThrowable(initialization::open)).isSameAs(first);
            assertThat(catchThrowable(initialization::open)).isSameAs(later);
            assertThat(logs.events.list).hasSize(2);
            assertThat(logs.events.list.get(0).getFormattedMessage()).contains("stage=prepare", "TS0480001",
                    "MongoCommandException code=24", "creationGranted=true", "creationInvoked=true");
            assertThat(logs.events.list.get(1).getFormattedMessage()).contains("stage=prepare", later.code().code());
            assertSafe(logs);
            verify(bridge, times(1)).claimConfiguration(anyString(), anyString());
            bootstrap.verify(() -> MongoConfigurationBootstrap.prepareWithAlerts(settings, "cluster", "cloud-cluster", OPERATION, 1,
                    alertScope, io.tapstate.core.alerting.AlertChannelPolicy.Deployment.CLOUD_MANAGED), times(2));
            bootstrap.verify(() -> MongoConfigurationBootstrap.resume(settings, "cluster", "cloud-cluster", OPERATION, 1), never());
        }
    }

    @Test
    void aRefusedPreparationKeepsTheResumePathInsteadOfCreatingAgain() {
        var settings = new MongoConnectionSettings("mongodb://fixture/config", null, Duration.ofSeconds(1));
        var properties = new CloudProperties();
        properties.setBaseUrl("https://cloud.example"); properties.setToken("token-secret-sentinel");
        properties.setClusterId("cluster"); properties.setAtlasUri(settings.uri());
        var cloud = CloudRuntimeSettings.resolve(properties);
        var bridge = mock(CloudSdkBridge.class);
        var alertScope = new io.tapstate.core.alerting.AlarmKey.Scope("organization", "cluster");
        when(bridge.alertScope()).thenReturn(java.util.Optional.of(alertScope));
        when(bridge.claimConfiguration(anyString(), anyString())).thenAnswer(call ->
                new CloudSdkBridge.ConfigurationInitialization("cluster", OPERATION, "CLAIMED", call.getArgument(1), true));
        var refused = new TapstateException(StoreError.INITIALIZATION_REFUSED, Map.of(), null);
        try (var domains = mockStatic(MongoConfigurationDomain.class);
                var bootstrap = mockStatic(MongoConfigurationBootstrap.class);
                var initialization = new CloudConfigurationInitialization(settings, cloud, bridge, BootId.fresh())) {
            domains.when(() -> MongoConfigurationDomain.openForBusinessStartup(settings, "cluster")).thenThrow(refused);
            bootstrap.when(() -> MongoConfigurationBootstrap.prepareWithAlerts(settings, "cluster", "cloud-cluster", OPERATION, 1,
                    alertScope, io.tapstate.core.alerting.AlertChannelPolicy.Deployment.CLOUD_MANAGED)).thenThrow(refused);
            bootstrap.when(() -> MongoConfigurationBootstrap.resume(settings, "cluster", "cloud-cluster", OPERATION, 1))
                    .thenThrow(refused);

            assertThat(catchThrowable(initialization::open)).isSameAs(refused);
            assertThat(catchThrowable(initialization::open)).isSameAs(refused);

            verify(bridge, times(1)).claimConfiguration(anyString(), anyString());
            bootstrap.verify(() -> MongoConfigurationBootstrap.prepareWithAlerts(settings, "cluster", "cloud-cluster", OPERATION, 1,
                    alertScope, io.tapstate.core.alerting.AlertChannelPolicy.Deployment.CLOUD_MANAGED), times(1));
            bootstrap.verify(() -> MongoConfigurationBootstrap.resume(settings, "cluster", "cloud-cluster", OPERATION, 1), times(1));
        }
    }

    @Test
    void anUntrustedDriverDetailCannotTurnTheDiagnosticIntoASecretOrLogInjection() {
        var settings = new MongoConnectionSettings("mongodb://fixture/config", null, Duration.ofSeconds(1));
        var properties = new CloudProperties();
        properties.setBaseUrl("https://cloud.example"); properties.setToken("token-secret-sentinel");
        properties.setClusterId("cluster"); properties.setAtlasUri(settings.uri());
        var bridge = mock(CloudSdkBridge.class);
        var refusal = new TapstateException(IoError.STORE_UNAVAILABLE,
                Map.of("detail", "MongoCommandException code=24\ncredential-secret-sentinel"),
                new IllegalArgumentException("cause-secret-sentinel"));
        doThrow(refusal).when(bridge).claimConfiguration(anyString(), anyString());
        try (var logs = new Logs(); var domains = mockStatic(MongoConfigurationDomain.class);
                var initialization = new CloudConfigurationInitialization(settings, CloudRuntimeSettings.resolve(properties), bridge, BootId.fresh())) {
            domains.when(() -> MongoConfigurationDomain.openForBusinessStartup(settings, "cluster")).thenThrow(refusal);
            assertThat(catchThrowable(initialization::open)).isSameAs(refusal);
            assertThat(logs.events.list).singleElement().satisfies(event ->
                    assertThat(event.getFormattedMessage()).contains("stage=claim", "TS0480001", "detail=none", "creationGranted=unknown"));
            assertSafe(logs);
        }
    }

    private static void assertSafe(Logs logs) {
        for (var event : logs.events.list) {
            assertThat(event.getFormattedMessage()).doesNotContain("secret-sentinel", "mongodb://", "https://", "\n");
            assertThat(event.getThrowableProxy()).isNull();
        }
    }

    private static final class Logs implements AutoCloseable {
        final Logger logger = (Logger) LoggerFactory.getLogger(CloudConfigurationInitialization.class);
        final Level previous = logger.getLevel();
        final ListAppender<ILoggingEvent> events = new ListAppender<>();
        Logs() {
            events.setContext(logger.getLoggerContext()); events.start();
            logger.setLevel(Level.WARN); logger.addAppender(events);
        }
        @Override public void close() { logger.detachAppender(events); events.stop(); logger.setLevel(previous); }
    }
}
