package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoReadBudget;
import io.tapstate.control.core.*;
import io.tapstate.control.core.CredentialAuthenticator.Request;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.*;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

/** Publishes a formal authentication owner independently from Hazelcast, claims and business readiness. */
final class StorageAuthentication implements AutoCloseable {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(StorageAuthentication.class);
    // Store operations also have a five-second cap, leaving time for transaction abort before HTTP expires.
    static final Duration AUTHORIZATION_READ_BUDGET = Duration.ofSeconds(10);
    private final MongoConfigurationDomain configuration;
    private final CloudRuntimeSettings cloud;
    private final CloudSdkBridge bridge;
    private final TokenSecrets secrets;
    private final Clock clock;
    private final ControlAuthProperties.CloudSessionLifetimes cloudSessionLifetimes;
    private final CloudClusterEgressAddressProvider egressAddresses;
    private final CloudAnalyticsConfigProvider analyticsConfig;
    private final byte[] signingKey;
    private final AtomicReference<Epoch> current = new AtomicReference<>();
    private final PendingAuthenticationCohorts<Optional<CredentialAuthentication>> pending;
    private final Bootstrap bootstrap;
    private final java.util.concurrent.atomic.AtomicBoolean pendingRecoveryObserved = new java.util.concurrent.atomic.AtomicBoolean();
    private volatile boolean closed;

    StorageAuthentication(MongoConfigurationDomain configuration, CloudRuntimeSettings cloud, CloudSdkBridge bridge,
            TokenSecrets secrets, Clock clock, byte[] signingKey) {
        this(configuration, cloud, bridge, secrets, clock, signingKey,
                new PendingAuthenticationCohorts<>(), defaultAnalyticsConfig(cloud, clock),
                ControlAuthProperties.CloudSessionLifetimes.DEFAULT);
    }

    StorageAuthentication(MongoConfigurationDomain configuration, CloudRuntimeSettings cloud, CloudSdkBridge bridge,
            TokenSecrets secrets, Clock clock, byte[] signingKey, CloudAnalyticsConfigProvider analyticsConfig) {
        this(configuration, cloud, bridge, secrets, clock, signingKey,
                new PendingAuthenticationCohorts<>(), analyticsConfig,
                ControlAuthProperties.CloudSessionLifetimes.DEFAULT);
    }

    StorageAuthentication(MongoConfigurationDomain configuration, CloudRuntimeSettings cloud, CloudSdkBridge bridge,
            TokenSecrets secrets, Clock clock, byte[] signingKey,
            PendingAuthenticationCohorts<Optional<CredentialAuthentication>> pending) {
        this(configuration, cloud, bridge, secrets, clock, signingKey,
                pending, defaultAnalyticsConfig(cloud, clock), ControlAuthProperties.CloudSessionLifetimes.DEFAULT);
    }

    StorageAuthentication(MongoConfigurationDomain configuration, CloudRuntimeSettings cloud, CloudSdkBridge bridge,
            TokenSecrets secrets, Clock clock, byte[] signingKey,
            ControlAuthProperties.CloudSessionLifetimes cloudSessionLifetimes) {
        this(configuration, cloud, bridge, secrets, clock, signingKey,
                new PendingAuthenticationCohorts<>(), defaultAnalyticsConfig(cloud, clock), cloudSessionLifetimes);
    }

    StorageAuthentication(MongoConfigurationDomain configuration, CloudRuntimeSettings cloud, CloudSdkBridge bridge,
            TokenSecrets secrets, Clock clock, byte[] signingKey, CloudAnalyticsConfigProvider analyticsConfig,
            ControlAuthProperties.CloudSessionLifetimes cloudSessionLifetimes) {
        this(configuration, cloud, bridge, secrets, clock, signingKey,
                new PendingAuthenticationCohorts<>(), analyticsConfig, cloudSessionLifetimes);
    }

    StorageAuthentication(MongoConfigurationDomain configuration, CloudRuntimeSettings cloud, CloudSdkBridge bridge,
            TokenSecrets secrets, Clock clock, byte[] signingKey,
            PendingAuthenticationCohorts<Optional<CredentialAuthentication>> pending,
            CloudAnalyticsConfigProvider analyticsConfig) {
        this(configuration, cloud, bridge, secrets, clock, signingKey,
                pending, analyticsConfig, ControlAuthProperties.CloudSessionLifetimes.DEFAULT);
    }

    StorageAuthentication(MongoConfigurationDomain configuration, CloudRuntimeSettings cloud, CloudSdkBridge bridge,
            TokenSecrets secrets, Clock clock, byte[] signingKey,
            PendingAuthenticationCohorts<Optional<CredentialAuthentication>> pending,
            ControlAuthProperties.CloudSessionLifetimes cloudSessionLifetimes) {
        this(configuration, cloud, bridge, secrets, clock, signingKey,
                pending, defaultAnalyticsConfig(cloud, clock), cloudSessionLifetimes);
    }

    StorageAuthentication(MongoConfigurationDomain configuration, CloudRuntimeSettings cloud, CloudSdkBridge bridge,
            TokenSecrets secrets, Clock clock, byte[] signingKey,
            PendingAuthenticationCohorts<Optional<CredentialAuthentication>> pending,
            CloudAnalyticsConfigProvider analyticsConfig,
            ControlAuthProperties.CloudSessionLifetimes cloudSessionLifetimes) {
        this.pending = Objects.requireNonNull(pending);
        this.configuration = configuration; this.cloud = Objects.requireNonNull(cloud);
        this.bridge = bridge; this.secrets = Objects.requireNonNull(secrets); this.clock = Objects.requireNonNull(clock);
        this.cloudSessionLifetimes = Objects.requireNonNull(cloudSessionLifetimes);
        this.egressAddresses = bridge == null ? (organizationId, clusterId) -> Optional.empty()
                : new CachedCloudClusterEgressAddressProvider(bridge, clock);
        this.analyticsConfig = analyticsConfig == null ? CloudAnalyticsConfigProvider.NONE : analyticsConfig;
        this.signingKey = signingKey.clone();
        bootstrap = configuration != null && cloud.cloud() && bridge != null
                && configuration.setupStates().load().phase() != StorageSetupStateStore.Phase.COMPLETE ? new Bootstrap() : null;
    }

    private static CloudAnalyticsConfigProvider defaultAnalyticsConfig(CloudRuntimeSettings cloud, Clock clock) {
        return cloud != null && cloud.cloud()
                ? new CachedCloudAnalyticsConfigProvider(cloud, clock)
                : CloudAnalyticsConfigProvider.NONE;
    }

    synchronized void install(StorageRuntime.Bound original) {
        if (closed || configuration == null) throw StorageRuntime.unavailable();
        var existing = current.get();
        if (existing != null) {
            if (existing.bound != original) throw StorageRuntime.unavailable();
            existing.requireActive(); return;
        }
        configuration.requireAuthenticationPublished(original.preparation());
        original.verifyAuthentication();
        Epoch candidate = new Epoch(original);
        original.requireAuthentication();
        if (bootstrap != null) bootstrap.sessions.handoffTo(
                original.cache().cloudSessions(original.preparation().authScope()), clock.instant());
        current.set(candidate);
    }

    synchronized void invalidateFormal() {
        current.set(null);
        pending.invalidate(unauthenticated());
        if (bootstrap != null) bootstrap.sessions.close();
    }

    LocalAuthenticationContext local() {
        return local(new MongoReadBudget(AUTHORIZATION_READ_BUDGET));
    }
    LocalAuthenticationContext local(MongoReadBudget budget) {
        Epoch original = selected();
        if (cloud.cloud()) throw new TapstateException(ControlError.AUTH_MODE_UNAVAILABLE, Map.of("mode", "cloud"), null);
        original.requireActive(budget); return original.local;
    }
    ManagedAuthenticationContext managed() {
        return managed(new MongoReadBudget(AUTHORIZATION_READ_BUDGET));
    }
    ManagedAuthenticationContext managed(MongoReadBudget budget) {
        return managed(budget, false);
    }
    ManagedAuthenticationContext managedRequest() {
        return managedRequest(new MongoReadBudget(AUTHORIZATION_READ_BUDGET));
    }
    ManagedAuthenticationContext managedRequest(MongoReadBudget budget) {
        return managed(budget, true);
    }
    private ManagedAuthenticationContext managed(MongoReadBudget budget, boolean requestScope) {
        if (!cloud.cloud()) throw new TapstateException(ControlError.AUTH_MODE_UNAVAILABLE, Map.of("mode", "on_prem"), null);
        // Incomplete Cloud setup intentionally retains the full bootstrap publication check until binding completes.
        if (current.get() == null && bootstrap != null && bootstrap.incomplete()) {
            bootstrap.requireActive(); return new ManagedAuthenticationContext(bootstrap.managed, bootstrap::requireActive);
        }
        Epoch original = selected();
        original.requireActive(budget, requestScope);
        if (requestScope) {
            return new ManagedAuthenticationContext(
                    managedRequestService(original, budget),
                    () -> original.requireActive(budget, true));
        }
        return new ManagedAuthenticationContext(original.managed, original::requireActive);
    }

    private CloudAuthenticationService managedRequestService(Epoch original, MongoReadBudget budget) {
        try {
            return original.managed(budget);
        } catch (TapstateException failure) {
            throw translateCloudAuthenticationFailure(failure);
        }
    }

    private static TapstateException translateCloudAuthenticationFailure(TapstateException failure) {
        if (failure.code() == IoError.CACHE_AUTH_FENCED || failure.code() == IoError.STORE_UNAVAILABLE) {
            return StorageRuntime.unavailable();
        }
        if (failure.code() == IoError.STORE_QUOTA_EXCEEDED) {
            return new TapstateException(ControlError.STORAGE_QUOTA_EXCEEDED, Map.of(), null);
        }
        return failure;
    }
    boolean consumePendingRecoveryObserved() {
        return pendingRecoveryObserved.getAndSet(false);
    }

    CredentialAuthenticator credentials() { return CredentialAuthenticator.scopedRequests(this::authenticateRequest); }

    private Optional<CredentialAuthentication> authenticateRequest(String presented, Request requested) {
        Request request = cloud.cloud() || TokenService.isMachineToken(presented) ? Request.ORDINARY : requested;
        try (var diagnosticStage = MongoHttpDiagnosticsScope.phase(MongoHttpDiagnosticsScope.Phase.AUTH_ATTEMPT)) {
            if (current.get() == null && bootstrap != null) return bootstrap.authenticate(presented);
            long deadline = System.nanoTime() + AUTHORIZATION_READ_BUDGET.toNanos();
            var budget = new MongoReadBudget(AUTHORIZATION_READ_BUDGET);
            Epoch original = selected();
            if (cloud.cloud()) return pending.validate(original, presented, deadline,
                    () -> authenticate(original, presented, budget), original::requireLocallyActive);
            return authenticate(original, presented, budget, request);
        }
    }

    private Optional<CredentialAuthentication> authenticate(Epoch original, String presented, MongoReadBudget budget) {
        return authenticate(original, presented, budget, Request.ORDINARY);
    }

    private Optional<CredentialAuthentication> authenticate(Epoch original, String presented, MongoReadBudget budget, Request request) {
        try (var diagnosticStage = MongoHttpDiagnosticsScope.phase(MongoHttpDiagnosticsScope.Phase.AUTH_VERIFY)) {
            Optional<VerifiedToken> verified;
            Optional<CredentialEvidence> evidence;
            Optional<String> organization = Optional.empty();
            Optional<io.tapstate.spi.store.StorageSetupScope> setup = Optional.empty();
            if (cloud.cloud()) {
                // Admission reads current publication once; the CACHE transaction is the session boundary.
                setup = original.requestSetup(budget);
                var authenticated = authenticateCloud(original, presented, budget);
                verified = authenticated.map(AuthenticatedCloudSession::identity);
                organization = authenticated.map(value -> value.clusterContext().organizationId());
                original.requireLocallyActive();
                evidence = verified.map(ignored -> new CredentialEvidence(CredentialType.CLOUD_SESSION,
                        Optional.empty(), original::requireLocallyActive));
            } else {
                var authenticated = original.authenticateTagged(presented, budget, request);
                verified = authenticated.map(AuthenticatedIdentity::identity);
                evidence = authenticated.map(value -> new CredentialEvidence(value.type(), value.configurationBinding(), () -> {
                    original.requireLocallyActive();
                    if (value.type() == CredentialType.HUMAN_JWT
                            && original.signer.verify(presented).filter(value.identity()::equals).isEmpty()) throw unauthenticated();
                }, value.humanToken()));
            }
            if (!cloud.cloud() && verified.isPresent()) {
                original.requireLocallyActive();
            }
            if (verified.isEmpty()) return Optional.empty();
            if (cloud.cloud() && organization.isEmpty()) return Optional.empty();
            VerifiedToken identity = verified.orElseThrow();
            return Optional.of(new CredentialAuthentication(identity, Optional.of(original.bound.preparation().authScope()),
                    organization, () -> {
                        try (var revalidationStage = MongoHttpDiagnosticsScope.phase(MongoHttpDiagnosticsScope.Phase.AUTH_REVALIDATE)) {
                            // Revalidation is a later IO operation, not the lifetime of the original request.
                            long deadline = System.nanoTime() + AUTHORIZATION_READ_BUDGET.toNanos();
                            var revalidation = new MongoReadBudget(AUTHORIZATION_READ_BUDGET);
                            var checked = cloud.cloud()
                                    ? pending.validate(original, presented, deadline,
                                            () -> authenticate(original, presented, revalidation), original::requireLocallyActive)
                                            .map(CredentialAuthentication::token)
                                    : original.authenticateTagged(presented, revalidation,
                                            request == Request.PIPELINE_STOP ? request : Request.ORDINARY).map(AuthenticatedIdentity::identity);
                            if (checked.filter(identity::equals).isEmpty()) throw unauthenticated();
                        }
                    }, evidence, setup));
        }
    }

    /** Converts the original successful verification, including its exact mechanism, into a local alert request. */
    io.tapstate.spi.store.AlertStore.Access alertAccess(CredentialAuthentication original,io.tapstate.spi.store.StorageSetupScope setup) {
        original.requireActive().run(); Epoch epoch=selected();
        if(cloud.cloud()||original.storageScope().filter(epoch.bound.preparation().authScope()::equals).isEmpty())throw unauthenticated();
        var evidence=original.evidence().orElseThrow(StorageAuthentication::unauthenticated);
        var identity=original.token();io.tapstate.core.alerting.AlertTestAuthority actor;
        if(evidence.type()==CredentialType.MACHINE_TOKEN)actor=new io.tapstate.core.alerting.AlertTestAuthority(
                io.tapstate.core.alerting.AlertTestAuthority.Mechanism.MACHINE_TOKEN,setup.installationId(),identity.subject(),identity.scope().name(),
                evidence.configurationTokenBinding().orElseThrow(StorageAuthentication::unauthenticated),null);
        else if(evidence.type()==CredentialType.HUMAN_JWT){var claims=evidence.humanToken().orElseThrow(StorageAuthentication::unauthenticated);
            actor=new io.tapstate.core.alerting.AlertTestAuthority(io.tapstate.core.alerting.AlertTestAuthority.Mechanism.HUMAN_JWT,
                    setup.installationId(),identity.subject(),identity.scope().name(),claims.verifierBinding(),claims.expiresAt());}
        else throw unauthenticated();
        return new io.tapstate.spi.store.AlertStore.Access(actor,original.requireActive(),()->{epoch.requireLocallyActive();evidence.requireLocallyActive().run();},
                ()->((HmacTokenSigner)epoch.signer).verifierBinding());
    }

    /** Reopens only a persisted original test authority; CONFIG still checks its token/user and original permission. */
    io.tapstate.spi.store.AlertStore.Access continueAlertTest(io.tapstate.core.alerting.AlertTestAuthority original) {
        Epoch epoch=selected();if(cloud.cloud())throw unauthenticated();
        return new io.tapstate.spi.store.AlertStore.Access(original,epoch::requireActive,epoch::requireLocallyActive,
                ()->((HmacTokenSigner)epoch.signer).verifierBinding());
    }

    private Optional<AuthenticatedCloudSession> authenticateCloud(Epoch original, String presented, MongoReadBudget budget) {
        try {
            return original.managed(budget).authenticateWithContext(presented);
        } catch (TapstateException failure) {
            if (failure.code() == IoError.CACHE_AUTH_FENCED || failure.code() == IoError.STORE_UNAVAILABLE)
                throw StorageRuntime.unavailable();
            if (failure.code() == IoError.STORE_QUOTA_EXCEEDED)
                throw new TapstateException(ControlError.STORAGE_QUOTA_EXCEEDED, Map.of(), null);
            original.requireActive(budget);
            throw failure;
        }
    }

    private final class Bootstrap {
        final StorageSetupScope setup = configuration.setupStates().load().scope();
        final BootstrapCloudSessions sessions;
        final CloudAuthenticationService managed;
        Bootstrap() {
            var identity = new CloudSessionIdentity(cloud.baseUrl().toString(), CloudSdkBridge.DEPLOYMENT_ORGANIZATION, cloud.clusterId());
            sessions = new BootstrapCloudSessions(identity, this::requireActive);
            var observer = CloudRuntimeConfiguration.authenticationObserver();
            managed = new CloudAuthenticationService(bridge, bridge,
                    new CloudSessionService(sessions, identity, secrets, clock, observer,
                            cloudSessionLifetimes.idleTtl(), cloudSessionLifetimes.absoluteTtl()),
                    observer, egressAddresses, analyticsConfig);
        }
        boolean incomplete() {
            return incomplete(setupView());
        }
        boolean incomplete(StorageSetupStateStore.View view) {
            return view.status().phase() != StorageSetupStateStore.Phase.COMPLETE
                    && view.cachePreparation().map(value -> value.authScope().authGeneration() == 1).orElse(true);
        }
        StorageSetupStateStore.View setupView() {
            try { return configuration.setupStates().loadView(); }
            catch (TapstateException unavailable) { throw StorageRuntime.unavailable(); }
        }
        void requireLocallyActive() {
            if (closed || current.get() != null) throw unauthenticated();
            sessions.requireLocallyActive();
        }
        void requireActive() {
            requireLocallyActive();
            var view = setupView();
            if (!view.status().scope().equals(setup) || !cloud.clusterId().equals(setup.clusterId())
                    || !incomplete(view)) throw unauthenticated();
        }
        Optional<CredentialAuthentication> authenticate(String credential) {
            requireLocallyActive();
            var verified = managed.authenticateWithContext(credential);
            if (verified.isEmpty()) return Optional.empty();
            var session = verified.orElseThrow();
            var organization = Optional.ofNullable(session.clusterContext().organizationId());
            if (organization.isEmpty()) return Optional.empty();
            var identity = session.identity(); requireLocallyActive();
            return Optional.of(new CredentialAuthentication(identity, Optional.empty(), organization, () -> {
                requireActive();
                if (managed.authenticate(credential).filter(identity::equals).isEmpty()) throw unauthenticated();
                requireActive();
            }, Optional.of(new CredentialEvidence(CredentialType.CLOUD_SESSION, Optional.empty(), this::requireLocallyActive)),
                    Optional.of(setup)));
        }
    }

    private Epoch selected() {
        if (closed) throw StorageRuntime.unavailable();
        Epoch selected = current.get(); if (selected == null) throw StorageRuntime.unavailable(); return selected;
    }

    private record AuthenticatedIdentity(VerifiedToken identity, CredentialType type, Optional<String> configurationBinding,
            Optional<io.tapstate.control.core.HumanTokenEvidence> humanToken) {
        AuthenticatedIdentity(VerifiedToken identity, CredentialType type, Optional<String> binding) { this(identity,type,binding,Optional.empty()); }
    }

    private final class Epoch {
        final StorageRuntime.Bound bound;
        final LocalAuthenticationContext local;
        final CloudAuthenticationService managed;
        final TokenSigner signer;
        Epoch(StorageRuntime.Bound bound) {
            this.bound = bound;
            var scope = bound.preparation().authScope();
            if (cloud.cloud() != (scope.mode() == StorageBinding.Mode.CLOUD)) throw StorageRuntime.unavailable();
            if (cloud.cloud()) {
                if (bridge == null || !cloud.clusterId().equals(scope.clusterId())) throw StorageRuntime.unavailable();
                local = null; signer = null;
                var identity = new CloudSessionIdentity(cloud.baseUrl().toString(), CloudSdkBridge.DEPLOYMENT_ORGANIZATION, cloud.clusterId());
                var observer = CloudRuntimeConfiguration.authenticationObserver();
                managed = new CloudAuthenticationService(bridge, bridge,
                        new CloudSessionService(bound.cache().cloudSessions(scope), identity, secrets, clock, observer,
                                cloudSessionLifetimes.idleTtl(), cloudSessionLifetimes.absoluteTtl()),
                        observer, egressAddresses, analyticsConfig);
            } else {
                managed = null;
                signer = new HmacTokenSigner(signingKey, HmacTokenSigner.DEFAULT_TTL, clock, scope);
                var access = new AccessTokenService(signer, clock);
                local = new LocalAuthenticationContext(new LoginService(configuration.users(), new BCryptPasswordHasher(), access),
                        new SessionService(bound.cache().sessions(scope), secrets, access, clock),
                        new ClusterIdentityService(configuration.clusterIdentity()), this::requireActive);
            }
        }
        CloudAuthenticationService managed(MongoReadBudget budget) {
            var observer = CloudRuntimeConfiguration.authenticationObserver();
            return new CloudAuthenticationService(bridge, bridge,
                    new CloudSessionService(bound.cache().cloudSessions(bound.preparation().authScope(), budget),
                            managed.identity(), secrets, clock, observer,
                            cloudSessionLifetimes.idleTtl(), cloudSessionLifetimes.absoluteTtl()),
                    observer, egressAddresses, analyticsConfig);
        }
        Optional<AuthenticatedIdentity> authenticateTagged(String presented, MongoReadBudget budget, Request request) {
            requireActive(budget, request != Request.ORDINARY);
            Optional<AuthenticatedIdentity> result = cloud.cloud() ? managed(budget).authenticate(presented)
                    .map(identity -> new AuthenticatedIdentity(identity, CredentialType.CLOUD_SESSION, Optional.empty()))
                    : TokenService.isMachineToken(presented)
                            ? new TokenService(configuration.tokens(budget), secrets, clock).authenticateBound(presented)
                                    .map(value -> new AuthenticatedIdentity(value.identity(), CredentialType.MACHINE_TOKEN, Optional.of(value.configurationBinding())))
                            : signer.verifyDetailed(presented).map(value -> new AuthenticatedIdentity(value.identity(), CredentialType.HUMAN_JWT, Optional.empty(), Optional.of(value.continuation())));
            if (request == Request.PIPELINE_START) requireLocallyActive();
            else requireActive(budget, request == Request.PIPELINE_STOP);
            return result;
        }
        void requireActive() { requireActive(new MongoReadBudget(AUTHORIZATION_READ_BUDGET)); }
        void requireActive(MongoReadBudget budget) {
            requireActive(budget, false);
        }
        private void requireActive(MongoReadBudget budget, boolean requestScope) {
            requirePublished(budget, requestScope);
            requireLocallyActive();
            try {
                if (requestScope) bound.cache().loadRequestAuthScope(bound.preparation().authScope(), budget);
                else bound.cache().loadAuthScope(bound.preparation().authScope(), budget);
            }
            catch (TapstateException unavailable) {
                throw authenticationStoreFailure("cache-authentication-scope", unavailable);
            }
            requireLocallyActive();
        }
        Optional<io.tapstate.spi.store.StorageSetupScope> requestSetup(MongoReadBudget budget) {
            requireLocallyActive();
            try {
                var setup = configuration.requestAuthenticationSetup(bound.preparation(), budget);
                requireLocallyActive();
                return setup;
            } catch (TapstateException unavailable) {
                throw authenticationStoreFailure("configuration-publication", unavailable);
            }
        }
        void requirePublished(MongoReadBudget budget) {
            requirePublished(budget, false);
        }
        void requirePublished(MongoReadBudget budget, boolean admission) {
            requireLocallyActive();
            try {
                if (admission) {
                    if (configuration.requireRequestAuthenticationPublished(bound.preparation(), budget)) {
                        pendingRecoveryObserved.set(true);
                    }
                } else {
                    configuration.requireAuthenticationPublished(bound.preparation(), budget);
                }
            }
            catch (TapstateException unavailable) {
                throw authenticationStoreFailure("configuration-publication", unavailable);
            }
            requireLocallyActive();
        }
        void requireLocallyActive() {
            bound.requireAuthentication();
            if (closed || current.get() != this) throw unauthenticated();
        }
    }

    @Override public synchronized void close() {
        closed = true; current.set(null);
        pending.close();
        if (bootstrap != null) bootstrap.sessions.close();
        java.util.Arrays.fill(signingKey, (byte)0);
    }

    private static TapstateException authenticationStoreFailure(String stage, TapstateException failure) {
        if (LOG.isWarnEnabled())
            LOG.warn("Storage authentication check failed [stage={}, error_code={}]", stage, failure.code().code());
        if (failure.code() == IoError.STORE_QUOTA_EXCEEDED)
            return new TapstateException(ControlError.STORAGE_QUOTA_EXCEEDED, Map.of(), null);
        if (failure.code() == IoError.STORE_UNAVAILABLE) return new AuthenticationStoreUnavailable();
        return StorageRuntime.unavailable();
    }

    static final class AuthenticationStoreUnavailable extends TapstateException {
        private AuthenticationStoreUnavailable() { super(ControlError.STORAGE_UNAVAILABLE, Map.of(), null); }
    }

    private static TapstateException unauthenticated() { return new TapstateException(ControlError.UNAUTHENTICATED, Map.of(), null); }
}
