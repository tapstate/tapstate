package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoReadBudget;
import io.tapstate.adapters.mongostore.StoreError;
import io.tapstate.control.core.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class StorageAuthenticationTest {
    @Test void stopChecksTheSamePublicationAndCacheScopeBeforeAndAfterJwtAndAtRevalidation() {
        withOpAuthentication(f -> {
            String jwt = new HmacTokenSigner(new byte[32], HmacTokenSigner.DEFAULT_TTL, f.clock, f.scope).issue("admin", Scope.ADMIN);
            clearInvocations(f.configuration, f.cache);
            var proof = f.authentication.credentials().authenticateContext(jwt, CredentialAuthenticator.Request.PIPELINE_STOP).orElseThrow();
            verify(f.configuration, times(2)).requireRequestAuthenticationPublished(eq(f.bound.preparation()), any(MongoReadBudget.class));
            verify(f.cache, times(2)).loadRequestAuthScope(eq(f.scope), any(MongoReadBudget.class));
            clearInvocations(f.configuration, f.cache);
            proof.requireActive().run();
            verify(f.configuration, times(2)).requireRequestAuthenticationPublished(eq(f.bound.preparation()), any(MongoReadBudget.class));
            verify(f.cache, times(2)).loadRequestAuthScope(eq(f.scope), any(MongoReadBudget.class));
            doThrow(new TapstateException(IoError.CACHE_AUTH_FENCED, Map.of(), null))
                    .when(f.cache).loadRequestAuthScope(eq(f.scope), any(MongoReadBudget.class));
            assertThatThrownBy(proof.requireActive()::run).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(ControlError.STORAGE_UNAVAILABLE));
        });
    }

    @Test void startAdmissionUsesOneAuthoritySnapshotAndRetainsExplicitRevalidation() {
        withOpAuthentication(f -> {
            String jwt = new HmacTokenSigner(new byte[32], HmacTokenSigner.DEFAULT_TTL, f.clock, f.scope)
                    .issue("admin", Scope.ADMIN);
            clearInvocations(f.configuration, f.cache);
            var proof = f.authentication.credentials().authenticateStartContext(jwt).orElseThrow();
            verify(f.configuration).requireRequestAuthenticationPublished(eq(f.bound.preparation()), any(MongoReadBudget.class));
            verify(f.cache).loadRequestAuthScope(eq(f.scope), any(MongoReadBudget.class));
            verify(f.configuration, never()).requireAuthenticationPublished(any(), any(MongoReadBudget.class));
            verify(f.cache, never()).loadAuthScope(any(), any(MongoReadBudget.class));
            proof.requireActive().run();
            verify(f.configuration, times(2)).requireAuthenticationPublished(eq(f.bound.preparation()), any(MongoReadBudget.class));
            verify(f.cache, times(2)).loadAuthScope(eq(f.scope), any(MongoReadBudget.class));
            f.now.set(f.clock.instant().plusSeconds(16 * 60));
            assertThatThrownBy(proof.evidence().orElseThrow().requireLocallyActive()::run)
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.UNAUTHENTICATED));
        });
    }

    @Test void startAdmissionRefusesRetiredCacheAndDoesNotHideRevokedMachineTokens() {
        withOpAuthentication(f -> {
            String jwt = new HmacTokenSigner(new byte[32], HmacTokenSigner.DEFAULT_TTL, f.clock, f.scope)
                    .issue("admin", Scope.ADMIN);
            doThrow(new TapstateException(IoError.CACHE_AUTH_FENCED, Map.of(), null))
                    .when(f.cache).loadRequestAuthScope(eq(f.scope), any(MongoReadBudget.class));
            assertThatThrownBy(() -> f.authentication.credentials().authenticateStartContext(jwt))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.STORAGE_UNAVAILABLE));
            var revoked = new TokenRecord("machine", "ADMIN", f.secrets.hash("test-secret"), true, f.clock.instant());
            when(f.tokens.find("machine")).thenReturn(Optional.of(revoked));
            assertThat(f.authentication.credentials().authenticateStartContext("cyxt_machine.test-secret")).isEmpty();
            verify(f.tokens).find("machine");
        });
    }

    @Test void formalMachineEvidenceRetainsTheVerifiedRecordAndHasAPureLocalGuard() {
        withOpAuthentication(f -> {
            var record = new TokenRecord("machine", "ADMIN", f.secrets.hash("test-secret"), false, f.clock.instant());
            when(f.tokens.find("machine")).thenReturn(Optional.of(record));
            var proof = f.authentication.credentials().authenticateContext("cyxt_machine.test-secret").orElseThrow();
            var evidence = proof.evidence().orElseThrow();
            assertThat(evidence.type()).isEqualTo(CredentialType.MACHINE_TOKEN);
            assertThat(evidence.configurationTokenBinding()).contains(record.authenticationBinding());
            clearInvocations(f.configuration, f.cache, f.tokens);
            evidence.requireLocallyActive().run();
            verifyNoInteractions(f.configuration, f.cache, f.tokens);
            f.authentication.invalidateFormal();
            assertThatThrownBy(evidence.requireLocallyActive()::run).isInstanceOf(TapstateException.class);
        });
    }

    @Test void formalHumanEvidenceKeepsSignedExpiryWithoutConsultingAConfigTokenOrCacheRow() {
        withOpAuthentication(f -> {
            String jwt = new HmacTokenSigner(new byte[32], HmacTokenSigner.DEFAULT_TTL, f.clock, f.scope).issue("machine-looking-username", Scope.ADMIN);
            var proof = f.authentication.credentials().authenticateContext(jwt).orElseThrow();
            var evidence = proof.evidence().orElseThrow();
            assertThat(evidence.type()).isEqualTo(CredentialType.HUMAN_JWT);
            assertThat(evidence.configurationTokenBinding()).isEmpty();
            clearInvocations(f.configuration, f.cache, f.tokens);
            evidence.requireLocallyActive().run();
            verifyNoInteractions(f.configuration, f.cache, f.tokens);
            f.now.set(f.clock.instant().plusSeconds(16 * 60));
            assertThatThrownBy(evidence.requireLocallyActive()::run).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(ControlError.UNAUTHENTICATED));
            verifyNoInteractions(f.configuration, f.cache, f.tokens);
        });
    }
    @Test void admissionKeepsTheAuthorityChecksAroundTheMachineRecordRead() {
        withOpAuthentication(f -> {
            var preparation = f.bound.preparation();
            var record = new TokenRecord("machine", "ADMIN", f.secrets.hash("test-secret"), false, f.clock.instant());
            when(f.tokens.find("machine")).thenAnswer(ignored -> {
                doThrow(new TapstateException(StoreError.INITIALIZATION_REFUSED, Map.of(), null))
                        .when(f.configuration).requireAuthenticationPublished(eq(preparation), any(MongoReadBudget.class));
                return Optional.of(record);
            });
            assertThatThrownBy(() -> f.authentication.credentials().authenticateContext("cyxt_machine.test-secret"))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.STORAGE_UNAVAILABLE));
            verify(f.configuration, times(2)).requireAuthenticationPublished(eq(preparation), any(MongoReadBudget.class));
            verify(f.cache, times(1)).loadAuthScope(eq(f.scope), any(MongoReadBudget.class));
            verify(f.tokens, times(1)).find("machine");
        });
    }

    @Test void changedCacheAuthorityStillRefusesTheFinalVerification() {
        withOpAuthentication(f -> {
            var reads = new java.util.concurrent.atomic.AtomicInteger();
            doAnswer(ignored -> {
                if (reads.incrementAndGet() == 2)
                    throw new TapstateException(IoError.CACHE_AUTH_FENCED, Map.of(), null);
                return null;
            }).when(f.cache).loadAuthScope(eq(f.scope), any(MongoReadBudget.class));
            String jwt = new HmacTokenSigner(new byte[32], HmacTokenSigner.DEFAULT_TTL, f.clock, f.scope).issue("admin", Scope.ADMIN);
            assertThatThrownBy(() -> f.authentication.credentials().authenticateContext(jwt))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.STORAGE_UNAVAILABLE));
            assertThat(reads).hasValue(2);
        });
    }

    @Test void epochInvalidationDuringVerificationAndReplacementAfterAdmissionRefuseTheOriginalOwner() {
        withOpAuthentication(f -> {
            String jwt = new HmacTokenSigner(new byte[32], HmacTokenSigner.DEFAULT_TTL, f.clock, f.scope).issue("admin", Scope.ADMIN);
            var proof = f.authentication.credentials().authenticateContext(jwt).orElseThrow();
            f.authentication.invalidateFormal();
            f.authentication.install(f.bound);
            assertThatThrownBy(proof.evidence().orElseThrow().requireLocallyActive()::run)
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.UNAUTHENTICATED));
            var reads = new java.util.concurrent.atomic.AtomicInteger();
            doAnswer(ignored -> {
                if (reads.incrementAndGet() == 2) f.authentication.invalidateFormal();
                return null;
            }).when(f.cache).loadAuthScope(eq(f.scope), any(MongoReadBudget.class));
            assertThatThrownBy(() -> f.authentication.credentials().authenticateContext(jwt))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.UNAUTHENTICATED));
            assertThat(reads).hasValue(2);
        });
    }

    @Test void laterRequestsAndExplicitRevalidationReadRevocationWithFreshBudgets() {
        withOpAuthentication(f -> {
            var record = new TokenRecord("machine", "ADMIN", f.secrets.hash("test-secret"), false, f.clock.instant());
            when(f.tokens.find("machine")).thenReturn(Optional.of(record));
            var proof = f.authentication.credentials().authenticateContext("cyxt_machine.test-secret").orElseThrow();
            when(f.tokens.find("machine")).thenReturn(Optional.of(new TokenRecord(
                    "machine", "ADMIN", record.secretHash(), true, record.createdAt())));
            assertThat(f.authentication.credentials().authenticateContext("cyxt_machine.test-secret")).isEmpty();
            assertThatThrownBy(proof.requireActive()::run).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(ControlError.UNAUTHENTICATED));
            verify(f.tokens, times(3)).find("machine");
            var budgets = org.mockito.ArgumentCaptor.forClass(MongoReadBudget.class);
            verify(f.configuration, times(6)).requireAuthenticationPublished(eq(f.bound.preparation()), budgets.capture());
            var values = budgets.getAllValues();
            assertThat(values.get(0)).isSameAs(values.get(1));
            assertThat(values.get(2)).isSameAs(values.get(3)).isNotSameAs(values.get(0));
            assertThat(values.get(4)).isSameAs(values.get(5)).isNotSameAs(values.get(2));
        });
    }

    @Test void machineRecordReplacementCannotRevalidateAnEarlierIdentity() {
        withOpAuthentication(f -> {
            var record = new TokenRecord("machine", "ADMIN", f.secrets.hash("test-secret"), false, f.clock.instant());
            when(f.tokens.find("machine")).thenReturn(Optional.of(record));
            var proof = f.authentication.credentials().authenticateContext("cyxt_machine.test-secret").orElseThrow();
            var replacement = new TokenRecord("machine", "READ", record.secretHash(), false, record.createdAt());
            when(f.tokens.find("machine")).thenReturn(Optional.of(replacement));
            assertThatThrownBy(proof.requireActive()::run).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(ControlError.UNAUTHENTICATED));
            var current = f.authentication.credentials().authenticateContext("cyxt_machine.test-secret").orElseThrow();
            assertThat(current.token().scope()).isEqualTo(Scope.READ);
            assertThat(current.evidence().orElseThrow().configurationTokenBinding()).contains(replacement.authenticationBinding());
            verify(f.tokens, times(3)).find("machine");
        });
    }

    @Test void simultaneousCloudRequestsValidateOneFrozenCohort() throws Exception {
        var properties = new CloudProperties();
        properties.setBaseUrl("https://cloud.example"); properties.setClusterId("cluster");
        properties.setAtlasUri("mongodb://localhost/config"); properties.setToken("test-runtime-token");
        var clock = Clock.fixed(Instant.parse("2026-10-26T09:00:00Z"), ZoneOffset.UTC);
        var configuration = mock(MongoConfigurationDomain.class);
        var states = mock(StorageSetupStateStore.class);
        when(configuration.setupStates()).thenReturn(states);
        when(states.load()).thenReturn(new StorageSetupStateStore.Status(
                new StorageSetupScope("cluster", "installation", "operation", 1), StorageSetupStateStore.Phase.COMPLETE, 1));
        var cache = mock(io.tapstate.adapters.mongostore.MongoCacheDomain.class);
        var bound = mock(StorageRuntime.Bound.class);
        var scope = new CacheAuthScope("cluster", 1, StorageBinding.Mode.CLOUD, "incarnation", 1);
        var preparation = new CachePreparation("operation", scope);
        when(bound.preparation()).thenReturn(preparation); when(bound.cache()).thenReturn(cache);
        var sessions = mock(CloudSessionStore.class);
        when(cache.cloudSessions(scope)).thenReturn(sessions);
        when(cache.cloudSessions(eq(scope), any(io.tapstate.adapters.mongostore.MongoReadBudget.class))).thenReturn(sessions);
        var identity = new CloudSessionIdentity("https://cloud.example", CloudSdkBridge.DEPLOYMENT_ORGANIZATION, "cluster");
        var context = new CloudSessionContext("organization", "cluster", "Org", "Cluster", "region");
        when(sessions.authenticate(eq(identity), eq("jti"), anyString(), any(), any(), any()))
                .thenReturn(Optional.of(new CloudSessionRecord(identity, "jti", "hash", "user", "WRITE", false,
                        clock.instant(), clock.instant(), clock.instant().plusSeconds(600), context)));
        try (var authentication = new StorageAuthentication(configuration, CloudRuntimeSettings.resolve(properties),
                mock(CloudSdkBridge.class), new RandomTokenSecrets(), clock, new byte[32],
                new PendingAuthenticationCohorts<>(Duration.ofSeconds(30), 4, 6));
                var executor = Executors.newFixedThreadPool(6)) {
            authentication.install(bound);
            String cookie = "tcs_" + Base64.getUrlEncoder().withoutPadding().encodeToString(
                    "jti".getBytes(java.nio.charset.StandardCharsets.UTF_8)) + ".secret";
            var ready = new CountDownLatch(6); var start = new CountDownLatch(1);
            var requests = new ArrayList<Future<CredentialAuthentication>>();
            for (int i = 0; i < 6; i++) requests.add(executor.submit(() -> {
                ready.countDown(); assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                return authentication.credentials().authenticateContext(cookie).orElseThrow();
            }));
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue(); start.countDown();
            for (var request : requests) assertThat(request.get(5, TimeUnit.SECONDS).organizationId()).contains("organization");
            verify(sessions, times(1)).authenticate(eq(identity), eq("jti"), anyString(), any(), any(), any());
            var checks = new ArrayList<Future<?>>();
            for (var request : requests) checks.add(executor.submit(() -> { request.get().requireActive().run(); return null; }));
            for (var check : checks) check.get(5, TimeUnit.SECONDS);
            verify(sessions, times(2)).authenticate(eq(identity), eq("jti"), anyString(), any(), any(), any());
            var mixed = new ArrayList<Future<?>>();
            for (int i = 0; i < 3; i++) mixed.add(executor.submit(() -> authentication.credentials().authenticateContext(cookie).orElseThrow()));
            for (int i = 0; i < 3; i++) mixed.add(executor.submit(() -> { requests.getFirst().get().requireActive().run(); return null; }));
            for (var check : mixed) check.get(5, TimeUnit.SECONDS);
            verify(sessions, times(3)).authenticate(eq(identity), eq("jti"), anyString(), any(), any(), any());
            when(sessions.authenticate(eq(identity), eq("jti"), anyString(), any(), any(), any()))
                    .thenReturn(Optional.of(new CloudSessionRecord(identity, "jti", "hash", "different-user", "WRITE", false,
                            clock.instant(), clock.instant(), clock.instant().plusSeconds(600), context)));
            var changed = new ArrayList<Future<?>>();
            for (var request : requests) changed.add(executor.submit(() -> { request.get().requireActive().run(); return null; }));
            for (var check : changed) assertThatThrownBy(() -> check.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class).cause().isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.UNAUTHENTICATED));
            verify(sessions, times(4)).authenticate(eq(identity), eq("jti"), anyString(), any(), any(), any());
            // A subsequent request must observe durable revocation, even for the identical cookie.
            when(sessions.authenticate(eq(identity), eq("jti"), anyString(), any(), any(), any())).thenReturn(Optional.empty());
            // Fill a new cohort without relying on scheduler timing or a completed result cache.
            var revoked = new ArrayList<Future<java.util.Optional<CredentialAuthentication>>>();
            for (int i = 0; i < 6; i++) revoked.add(executor.submit(() -> authentication.credentials().authenticateContext(cookie)));
            for (var request : revoked) assertThat(request.get(5, TimeUnit.SECONDS)).isEmpty();
            verify(sessions, times(5)).authenticate(eq(identity), eq("jti"), anyString(), any(), any(), any());
        }
    }

    @Test void formalCloudIdentityAndOrganizationUseOneCommittedValidation() {
        var properties = new CloudProperties();
        properties.setBaseUrl("https://cloud.example"); properties.setClusterId("cluster");
        properties.setAtlasUri("mongodb://localhost/config"); properties.setToken("test-runtime-token");
        var cloud = CloudRuntimeSettings.resolve(properties);
        var clock = Clock.fixed(Instant.parse("2026-10-26T09:00:00Z"), ZoneOffset.UTC);
        var configuration = mock(MongoConfigurationDomain.class);
        var states = mock(StorageSetupStateStore.class);
        when(configuration.setupStates()).thenReturn(states);
        when(states.load()).thenReturn(new StorageSetupStateStore.Status(
                new StorageSetupScope("cluster", "installation", "operation", 1), StorageSetupStateStore.Phase.COMPLETE, 1));
        var cache = mock(io.tapstate.adapters.mongostore.MongoCacheDomain.class);
        var bound = mock(StorageRuntime.Bound.class);
        var scope = new CacheAuthScope("cluster", 1, StorageBinding.Mode.CLOUD, "incarnation", 1);
        var preparation = new CachePreparation("operation", scope);
        var currentSetup = new StorageSetupScope("cluster", "installation", "operation", 7);
        when(configuration.requestAuthenticationSetup(eq(preparation), any(MongoReadBudget.class)))
                .thenReturn(Optional.of(currentSetup));
        when(bound.preparation()).thenReturn(preparation); when(bound.cache()).thenReturn(cache);
        var sessions = mock(CloudSessionStore.class);
        when(cache.cloudSessions(scope)).thenReturn(sessions);
        when(cache.cloudSessions(eq(scope), any(io.tapstate.adapters.mongostore.MongoReadBudget.class))).thenReturn(sessions);
        var identity = new CloudSessionIdentity("https://cloud.example", CloudSdkBridge.DEPLOYMENT_ORGANIZATION, "cluster");
        var context = new CloudSessionContext("organization", "cluster", "Org", "Cluster", "region");
        when(sessions.authenticate(eq(identity), eq("jti"), anyString(), any(), any(), any()))
                .thenReturn(Optional.of(new CloudSessionRecord(identity, "jti", "hash", "user", "WRITE", false,
                        clock.instant(), clock.instant(), clock.instant().plusSeconds(600), context)));
        try (var authentication = new StorageAuthentication(configuration, cloud, mock(CloudSdkBridge.class),
                new RandomTokenSecrets(), clock, new byte[32])) {
            authentication.install(bound);
            String cookie = "tcs_" + Base64.getUrlEncoder().withoutPadding().encodeToString("jti".getBytes(java.nio.charset.StandardCharsets.UTF_8)) + ".secret";
            var proof = authentication.credentials().authenticateContext(cookie).orElseThrow();
            assertThat(proof.organizationId()).contains("organization");
            assertThat(proof.storageScope()).contains(scope);
            assertThat(proof.setupScope()).contains(currentSetup);
            verify(sessions, times(1)).authenticate(eq(identity), eq("jti"), anyString(), any(), any(), any());
            var budgets = org.mockito.ArgumentCaptor.forClass(io.tapstate.adapters.mongostore.MongoReadBudget.class);
            verify(cache, times(1)).cloudSessions(eq(scope), budgets.capture());
            assertThat(budgets.getAllValues()).hasSize(1);
            verify(configuration, times(1)).requestAuthenticationSetup(eq(preparation), any(io.tapstate.adapters.mongostore.MongoReadBudget.class));
            var evidence = proof.evidence().orElseThrow();
            assertThat(evidence.type()).isEqualTo(CredentialType.CLOUD_SESSION);
            assertThat(evidence.configurationTokenBinding()).isEmpty();
            clearInvocations(configuration, cache, sessions);
            evidence.requireLocallyActive().run();
            verifyNoInteractions(configuration, cache, sessions);
            var caller = StorageControlAccess.ordinary(StorageBinding.Mode.CLOUD,
                    () -> { throw new AssertionError("validated setup scope must be reused"); },
                    TapstatePrincipal.cloudSession(proof.token()), proof);
            assertThat(caller.setup()).isEqualTo(currentSetup);
            verify(sessions).authenticate(eq(identity), eq("jti"), anyString(), any(), any(), any());
            when(sessions.authenticate(eq(identity), eq("jti"), anyString(), any(), any(), any()))
                    .thenThrow(new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "timeout"), null));
            assertThatThrownBy(proof.requireActive()::run).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(ControlError.STORAGE_UNAVAILABLE));
            when(sessions.authenticate(eq(identity), eq("jti"), anyString(), any(), any(), any())).thenReturn(Optional.empty());
            doThrow(StorageRuntime.unavailable()).when(configuration)
                    .requestAuthenticationSetup(eq(preparation), any(io.tapstate.adapters.mongostore.MongoReadBudget.class));
            assertThatThrownBy(proof.requireActive()::run).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(ControlError.STORAGE_UNAVAILABLE));
        }
    }

    @Test void cloudSetupUsesTheOriginalSdkFlowAndCompletedSetupCannotReopenTemporaryAuthentication() {
        var properties = new CloudProperties();
        properties.setBaseUrl("https://cloud.example"); properties.setClusterId("cluster");
        properties.setAtlasUri("mongodb://localhost/config"); properties.setToken("test-runtime-token");
        var cloud = CloudRuntimeSettings.resolve(properties);
        var clock = Clock.fixed(Instant.parse("2026-10-20T10:00:00Z"), ZoneOffset.UTC);
        var sdk = new CloudSdkBridge.SdkRuntime() {
            @Override public CloudSdkBridge.ExchangeResult exchange(String code) {
                return new CloudSdkBridge.ExchangeResult("signed-jwt", "organization", "cluster", "Org", "Cluster", "region");
            }
            @Override public io.tapstate.cloud.sdk.client.ClusterEgressAddress currentEgressAddress() {
                return new io.tapstate.cloud.sdk.client.ClusterEgressAddress("organization", "cluster", "192.0.2.7", "STABLE");
            }
            @Override public CloudSdkBridge.VerifiedClaims verify(String jwt) {
                return new CloudSdkBridge.VerifiedClaims("user", "organization", "cluster", "jti", clock.instant().plusSeconds(600),
                        "https://cloud.example", "cluster.example", List.of("workload:write"));
            }
            @Override public boolean verifyCallback(String method, String time, String nonce, String data, String signature) { return true; }
            @Override public void report(String cluster, String nonce, CloudRuntimeStatus status, String token) { throw new AssertionError(); }
        };
        var scope = new StorageSetupScope("cluster", "installation", "operation", 1);
        var phase = new AtomicReference<>(StorageSetupStateStore.Phase.CONFIG_PREPARED);
        var configuration = mock(MongoConfigurationDomain.class); var states = mock(StorageSetupStateStore.class);
        when(configuration.setupStates()).thenReturn(states);
        when(configuration.bindings()).thenReturn(mock(StorageBindingStore.class));
        when(states.load()).thenAnswer(ignored -> new StorageSetupStateStore.Status(scope, phase.get(),
                phase.get() == StorageSetupStateStore.Phase.CONFIG_PREPARED ? 0 : 1));
        when(states.loadView()).thenAnswer(ignored -> new StorageSetupStateStore.View(states.load(), Optional.empty(), Optional.empty()));
        try (var authentication = new StorageAuthentication(configuration, cloud, new CloudSdkBridge(cloud, sdk),
                new RandomTokenSecrets(), clock, new byte[32])) {
            var original = authentication.managed();
            var bootstrapReadOnly = authentication.managedRequest();
            bootstrapReadOnly.requireActive().run();
            var created = original.service().exchangeCode("code", "cluster.example");
            assertThat(original.service().clusterContextView(created.token()).orElseThrow().ec2PublicIp()).isEqualTo("192.0.2.7");
            var bootstrap = org.springframework.test.util.ReflectionTestUtils.getField(authentication, "bootstrap");
            var temporary = (BootstrapCloudSessions)org.springframework.test.util.ReflectionTestUtils.getField(bootstrap, "sessions");
            var counted = spy(temporary);
            var service = (io.tapstate.control.core.CloudSessionService)org.springframework.test.util.ReflectionTestUtils.getField(original.service(), "sessions");
            org.springframework.test.util.ReflectionTestUtils.setField(service, "sessions", counted);
            clearInvocations(states);
            assertThat(authentication.credentials().authenticateContext("malformed-cookie")).isEmpty();
            verifyNoInteractions(states);
            var proof = authentication.credentials().authenticateContext(created.token()).orElseThrow();
            verify(states, times(1)).loadView();
            assertThat(proof.setupScope()).contains(scope);
            assertThat(proof.storageScope()).isEmpty();
            assertThat(proof.organizationId()).contains("organization");
            verify(counted, times(1)).authenticate(any(), anyString(), anyString(), any(), any(), any());
            var evidence = proof.evidence().orElseThrow();
            clearInvocations(configuration, states);
            evidence.requireLocallyActive().run();
            verifyNoInteractions(configuration, states);
            clearInvocations(counted);
            proof.requireActive().run();
            verify(counted, times(1)).authenticate(any(), anyString(), anyString(), any(), any(), any());
            var recovered = new CachePreparation(scope.operationId(),
                    new CacheAuthScope(scope.clusterId(), 1, StorageBinding.Mode.CLOUD, "recovered-incarnation", 2));
            doReturn(new StorageSetupStateStore.View(
                    new StorageSetupStateStore.Status(scope, StorageSetupStateStore.Phase.STORAGE_BOUND, 1),
                    Optional.empty(), Optional.of(recovered))).when(states).loadView();
            assertThatThrownBy(() -> authentication.credentials().authenticateContext(created.token()))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.UNAUTHENTICATED));
            doThrow(StorageRuntime.unavailable()).when(states).loadView();
            assertThatThrownBy(() -> authentication.credentials().authenticateContext(created.token()))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.STORAGE_UNAVAILABLE));
            doAnswer(ignored -> new StorageSetupStateStore.View(states.load(), Optional.empty(), Optional.empty()))
                    .when(states).loadView();
            phase.set(StorageSetupStateStore.Phase.COMPLETE);
            assertThatThrownBy(proof.requireActive()::run).isInstanceOf(TapstateException.class);
            assertThatThrownBy(authentication::managed).isInstanceOf(TapstateException.class);
            assertThatThrownBy(authentication::managedRequest).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> original.service().exchangeCode("late-code", "cluster.example")).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> original.service().invalidateJwt("jti")).isInstanceOf(TapstateException.class);
            verify(configuration, never()).users();
            verify(configuration, never()).tokens();
            temporary.close();
            assertThatThrownBy(evidence.requireLocallyActive()::run).isInstanceOf(TapstateException.class);
        }
    }

    @Test void managedRequestUsesRequestScopedPublicationAndSessionBudgetWithoutFullReaudit() {
        withOpAuthentication(f -> assertThatThrownBy(f.authentication::managedRequest)
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.AUTH_MODE_UNAVAILABLE)));
        var properties = new CloudProperties();
        properties.setBaseUrl("https://cloud.example"); properties.setClusterId("cluster");
        properties.setAtlasUri("mongodb://localhost/config"); properties.setToken("test-runtime-token");
        var cloud = CloudRuntimeSettings.resolve(properties);
        var clock = Clock.fixed(Instant.parse("2026-10-26T09:00:00Z"), ZoneOffset.UTC);
        var configuration = mock(MongoConfigurationDomain.class);
        var states = mock(StorageSetupStateStore.class);
        when(configuration.setupStates()).thenReturn(states);
        when(states.load()).thenReturn(new StorageSetupStateStore.Status(
                new StorageSetupScope("cluster", "installation", "operation", 1), StorageSetupStateStore.Phase.COMPLETE, 1));
        var cache = mock(io.tapstate.adapters.mongostore.MongoCacheDomain.class);
        var bound = mock(StorageRuntime.Bound.class);
        var scope = new CacheAuthScope("cluster", 1, StorageBinding.Mode.CLOUD, "incarnation", 1);
        var preparation = new CachePreparation("operation", scope);
        when(bound.preparation()).thenReturn(preparation); when(bound.cache()).thenReturn(cache);
        var sessions = mock(CloudSessionStore.class);
        when(cache.cloudSessions(scope)).thenReturn(sessions);
        when(cache.cloudSessions(eq(scope), any(MongoReadBudget.class))).thenReturn(sessions);
        var identity = new CloudSessionIdentity("https://cloud.example", CloudSdkBridge.DEPLOYMENT_ORGANIZATION, "cluster");
        var context = new CloudSessionContext("organization", "cluster", "Org", "Cluster", "region");
        when(sessions.authenticate(eq(identity), eq("jti"), anyString(), any(), any(), any()))
                .thenReturn(Optional.of(new CloudSessionRecord(identity, "jti", "hash", "user", "WRITE", false,
                        clock.instant(), clock.instant(), clock.instant().plusSeconds(600), context)));
        try (var authentication = new StorageAuthentication(configuration, cloud, mock(CloudSdkBridge.class),
                new RandomTokenSecrets(), clock, new byte[32])) {
            authentication.install(bound);
            clearInvocations(configuration, cache, sessions);
            var callerBudget = new MongoReadBudget(Duration.ofSeconds(3));
            var selected = authentication.managedRequest(callerBudget);
            verify(configuration, times(1)).requireRequestAuthenticationPublished(eq(preparation), same(callerBudget));
            verify(cache, times(1)).loadRequestAuthScope(eq(scope), same(callerBudget));
            verify(configuration, never()).requireAuthenticationPublished(any(), any(MongoReadBudget.class));
            verify(cache, never()).loadAuthScope(any(), any(MongoReadBudget.class));
            String cookie = "tcs_" + Base64.getUrlEncoder().withoutPadding().encodeToString("jti".getBytes(java.nio.charset.StandardCharsets.UTF_8)) + ".secret";
            assertThat(selected.service().userEmail(cookie)).isEmpty();
            assertThat(selected.service().clusterContextView(cookie)).isPresent();
            verify(cache, times(1)).cloudSessions(eq(scope), same(callerBudget));
            verify(cache, never()).cloudSessions(scope);
            selected.requireActive().run();
            verify(configuration, times(2)).requireRequestAuthenticationPublished(eq(preparation), same(callerBudget));
            verify(cache, times(2)).loadRequestAuthScope(eq(scope), same(callerBudget));
            verify(configuration, never()).requireAuthenticationPublished(any(), any(MongoReadBudget.class));
            verify(cache, never()).loadAuthScope(any(), any(MongoReadBudget.class));

            when(cache.cloudSessions(eq(scope), any(MongoReadBudget.class)))
                    .thenThrow(new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "budget"), null))
                    .thenThrow(new TapstateException(IoError.CACHE_AUTH_FENCED, Map.of(), null))
                    .thenThrow(new TapstateException(IoError.STORE_QUOTA_EXCEEDED, Map.of(), null))
                    .thenThrow(new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "x", "field", "y"), null));
            assertThatThrownBy(authentication::managedRequest).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(ControlError.STORAGE_UNAVAILABLE));
            assertThatThrownBy(authentication::managedRequest).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(ControlError.STORAGE_UNAVAILABLE));
            assertThatThrownBy(authentication::managedRequest).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(ControlError.STORAGE_QUOTA_EXCEEDED));
            assertThatThrownBy(authentication::managedRequest).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));

            authentication.invalidateFormal();
            assertThatThrownBy(selected.requireActive()::run).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(ControlError.UNAUTHENTICATED));
        }
    }

    private record OpFixture(StorageAuthentication authentication, MongoConfigurationDomain configuration,
            io.tapstate.adapters.mongostore.MongoCacheDomain cache, TokenStore tokens, TokenSecrets secrets,
            CacheAuthScope scope, Clock clock, AtomicReference<Instant> now, StorageRuntime.Bound bound) { }

    private static void withOpAuthentication(java.util.function.Consumer<OpFixture> action) {
        var now = new AtomicReference<>(Instant.parse("2026-10-27T00:00:00Z"));
        Clock clock = new Clock() {
            @Override public ZoneId getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(ZoneId zone) { return this; }
            @Override public Instant instant() { return now.get(); }
        };
        var configuration = mock(MongoConfigurationDomain.class);
        var cache = mock(io.tapstate.adapters.mongostore.MongoCacheDomain.class);
        var scope = new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "incarnation", 1);
        var bound = mock(StorageRuntime.Bound.class);
        when(bound.preparation()).thenReturn(new CachePreparation("operation", scope));
        when(bound.cache()).thenReturn(cache);
        when(configuration.users()).thenReturn(mock(UserStore.class));
        when(configuration.clusterIdentity()).thenReturn(mock(ClusterIdentityStore.class));
        when(cache.sessions(scope)).thenReturn(mock(SessionStore.class));
        var tokens = mock(TokenStore.class);
        when(configuration.tokens(any(io.tapstate.adapters.mongostore.MongoReadBudget.class))).thenReturn(tokens);
        var secrets = new RandomTokenSecrets();
        try (var authentication = new StorageAuthentication(configuration, CloudRuntimeSettings.resolve(new CloudProperties()), null, secrets, clock, new byte[32])) {
            authentication.install(bound);
            action.accept(new OpFixture(authentication, configuration, cache, tokens, secrets, scope, clock, now, bound));
        }
    }
}
