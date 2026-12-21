package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.CloudSessionIdentity;
import io.tapstate.spi.store.CloudSessionContext;
import io.tapstate.spi.store.CloudSessionRecord;
import io.tapstate.spi.store.CloudSessionStore;
import io.tapstate.spi.store.IoError;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CloudAuthenticationServiceTest {

    private static final Instant NOW = Instant.parse("2026-09-28T10:00:00Z");
    private static final String AUDIENCE = "cluster-a.customer.example";
    private static final CloudSessionIdentity DEPLOYMENT =
            new CloudSessionIdentity("https://cloud.example", "org-a", "cluster-a");
    private final MutableClock clock = new MutableClock();
    private final MemoryStore store = new MemoryStore();
    private final TokenSecrets secrets = new TokenSecrets() {
        @Override public GeneratedSecret generate() { return new GeneratedSecret("unused-public-id", "secret", "hash-secret"); }
        @Override public String hash(String secret) { return "hash-" + secret; }
        @Override public boolean matches(String secret, String hash) { return hash(secret).equals(hash); }
    };
    private final CloudSessionService sessions = new CloudSessionService(store, DEPLOYMENT, secrets, clock);

    @Test
    void identityAndContextComeFromOneValidationAndTheNextRequestStillSeesRevocation() {
        var context = new CloudSessionContext("org-a", "cluster-a", "Organization", "Cluster", "region");
        String cookie = sessions.create(new CloudLoginIdentity(DEPLOYMENT, "user", "org-a", "cluster-a",
                "single-read", Scope.WRITE, NOW.plusSeconds(900)), context).orElseThrow().token();
        var service = new CloudAuthenticationService((code, cluster) -> { throw new AssertionError("no exchange"); },
                (jwt, target, audience) -> { throw new AssertionError("no JWT refresh"); }, sessions);

        var authenticated = service.authenticateWithContext(cookie).orElseThrow();
        assertThat(authenticated.identity()).isEqualTo(new VerifiedToken("user", Scope.WRITE));
        assertThat(authenticated.clusterContext()).isEqualTo(context);
        assertThat(store.authentications).isEqualTo(1);
        assertThat(service.logout(cookie)).isTrue();
        assertThat(service.authenticateWithContext(cookie)).isEmpty();
        assertThat(store.authentications).isEqualTo(2);
    }

    @Test
    void contextualAuthenticationDoesNotGrantAnOrganizationForALegacySessionOrWrongSecret() {
        String cookie = sessions.create(login("legacy-context", NOW.plusSeconds(900))).orElseThrow().token();
        assertThat(sessions.authenticateWithContext(cookie)).isEmpty();
        var context = new CloudSessionContext("org-a", "cluster-a", "Organization", "Cluster", "region");
        String contextual = sessions.create(new CloudLoginIdentity(DEPLOYMENT, "user", "org-a", "cluster-a",
                "wrong-secret", Scope.WRITE, NOW.plusSeconds(900)), context).orElseThrow().token();
        assertThat(sessions.authenticateWithContext(contextual.replace(".secret", ".incorrect"))).isEmpty();
    }

    @Test
    void contextViewUsesTheCurrentAddressInsteadOfTheLoginSnapshot() {
        CloudSessionContext snapshot = new CloudSessionContext("org-a", "cluster-a", "Organization", "Cluster",
                "us-east-1", "198.51.100.1", "DYNAMIC");
        String cookie = sessions.create(new CloudLoginIdentity(DEPLOYMENT, "stable-user-a", "org-a", "cluster-a",
                "address-jti", Scope.WRITE, NOW.plusSeconds(900)), snapshot).orElseThrow().token();
        AtomicInteger providerCalls = new AtomicInteger();
        CloudClusterEgressAddressProvider provider = (organizationId, clusterId) -> {
            providerCalls.incrementAndGet();
            assertThat(organizationId).isEqualTo("org-a");
            assertThat(clusterId).isEqualTo("cluster-a");
            return Optional.of(new CloudClusterEgressAddress("org-a", "cluster-a", "203.0.113.42", "STABLE"));
        };
        CloudAuthenticationService service = new CloudAuthenticationService((code, cluster) -> "unused",
                (jwt, target, audience) -> {
                    throw new AssertionError("context reads must not refresh authentication");
                }, sessions, CloudAuthenticationObserver.NONE, provider);

        assertThat(service.clusterContextView(cookie).orElseThrow()).isEqualTo(new CloudClusterContextView(
                "org-a", "cluster-a", "Organization", "Cluster", "us-east-1", "203.0.113.42", "STABLE"));
        assertThat(service.authenticate(cookie)).isPresent();
        assertThat(providerCalls).hasValue(1);
    }

    @Test
    void contextViewDoesNotPresentTheLoginSnapshotAsCurrentWhenCloudIsUnavailable() {
        CloudSessionContext snapshot = new CloudSessionContext("org-a", "cluster-a", "Organization", "Cluster",
                "us-east-1", "198.51.100.1", "DYNAMIC");
        String missingAddressCookie = sessions.create(new CloudLoginIdentity(DEPLOYMENT, "stable-user-a", "org-a",
                "cluster-a", "missing-address-jti", Scope.WRITE, NOW.plusSeconds(900)), snapshot)
                .orElseThrow().token();
        CloudAuthenticationService service = new CloudAuthenticationService((code, cluster) -> "unused",
                (jwt, target, audience) -> Optional.empty(), sessions, CloudAuthenticationObserver.NONE,
                (organizationId, clusterId) -> Optional.empty());

        assertThat(service.clusterContextView(missingAddressCookie).orElseThrow()).isEqualTo(new CloudClusterContextView(
                "org-a", "cluster-a", "Organization", "Cluster", "us-east-1", null, null));
    }

    @Test
    void legacyConstructorLeavesCurrentAddressUnavailableInsteadOfReusingTheLoginSnapshot() {
        CloudSessionContext snapshot = new CloudSessionContext("org-a", "cluster-a", "Organization", "Cluster",
                "us-east-1", "198.51.100.1", "DYNAMIC");
        String cookie = sessions.create(new CloudLoginIdentity(DEPLOYMENT, "stable-user-a", "org-a", "cluster-a",
                "legacy-constructor-jti", Scope.WRITE, NOW.plusSeconds(900)), snapshot).orElseThrow().token();
        CloudAuthenticationService service = new CloudAuthenticationService((code, cluster) -> "unused",
                (jwt, target, audience) -> Optional.empty(), sessions);

        assertThat(service.clusterContextView(cookie).orElseThrow()).isEqualTo(new CloudClusterContextView(
                "org-a", "cluster-a", "Organization", "Cluster", "us-east-1", null, null));
    }

    @Test
    void contextViewRejectsCurrentAddressMetadataForAnotherCluster() {
        CloudSessionContext snapshot = new CloudSessionContext("org-a", "cluster-a", "Organization", "Cluster",
                "us-east-1", "198.51.100.1", "DYNAMIC");
        String cookie = sessions.create(new CloudLoginIdentity(DEPLOYMENT, "stable-user-a", "org-a", "cluster-a",
                "wrong-address-scope-jti", Scope.WRITE, NOW.plusSeconds(900)), snapshot).orElseThrow().token();
        CloudAuthenticationService service = new CloudAuthenticationService((code, cluster) -> "unused",
                (jwt, target, audience) -> Optional.empty(), sessions, CloudAuthenticationObserver.NONE,
                (organizationId, clusterId) -> Optional.of(
                        new CloudClusterEgressAddress("other-org", "cluster-a", "203.0.113.42", "STABLE")));

        assertThat(service.clusterContextView(cookie).orElseThrow()).isEqualTo(new CloudClusterContextView(
                "org-a", "cluster-a", "Organization", "Cluster", "us-east-1", null, null));
    }

    @Test
    void diagnosticsIdentifyTheFailingPhaseWithoutRepeatingTheExchange() {
        List<CloudAuthenticationObserver.Stage> phases = new ArrayList<>();
        List<CloudAuthenticationObserver.SessionRejection> rejections = new ArrayList<>();
        AtomicInteger exchanges = new AtomicInteger();
        CloudAuthenticationObserver observer = new CloudAuthenticationObserver() {
            @Override public void entering(Stage stage) { phases.add(stage); }
            @Override public void sessionRejected(SessionRejection reason) { rejections.add(reason); }
        };
        CloudSessionService observedSessions = new CloudSessionService(store, DEPLOYMENT, secrets, clock, observer);
        CloudAuthenticationService deniedProof = new CloudAuthenticationService((code, cluster) -> {
            exchanges.incrementAndGet();
            return "jwt";
        }, (jwt, target, audience) -> Optional.empty(), observedSessions, observer);
        assertThatThrownBy(() -> deniedProof.exchangeCode("code", AUDIENCE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.UNAUTHENTICATED));
        assertThat(phases).containsExactly(CloudAuthenticationObserver.Stage.CODE_EXCHANGE,
                CloudAuthenticationObserver.Stage.JWT_VERIFICATION);
        assertThat(exchanges.get()).isEqualTo(1);
        assertThat(rejections).isEmpty();

        phases.clear();
        CloudAuthenticationService expiredProof = new CloudAuthenticationService((code, cluster) -> "jwt",
                (jwt, target, audience) -> Optional.of(login("expired", NOW)), observedSessions, observer);
        assertThatThrownBy(() -> expiredProof.exchangeCode("new-code", AUDIENCE))
                .isInstanceOf(TapstateException.class);
        assertThat(phases).containsExactly(CloudAuthenticationObserver.Stage.CODE_EXCHANGE,
                CloudAuthenticationObserver.Stage.JWT_VERIFICATION, CloudAuthenticationObserver.Stage.SESSION_CREATE);
        assertThat(rejections).containsExactly(CloudAuthenticationObserver.SessionRejection.JWT_EXPIRED);
    }

    @Test
    void sessionDiagnosticsDistinguishContextScopeAndDuplicateOrEarlyRevocationRejections() {
        List<CloudAuthenticationObserver.SessionRejection> rejections = new ArrayList<>();
        CloudAuthenticationObserver observer = new CloudAuthenticationObserver() {
            @Override public void sessionRejected(SessionRejection reason) { rejections.add(reason); }
        };
        CloudSessionService observed = new CloudSessionService(store, DEPLOYMENT, secrets, clock, observer);
        assertThat(observed.create(new CloudLoginIdentity(
                new CloudSessionIdentity(DEPLOYMENT.issuer(), "other-org", "cluster-a"),
                "stable-user", "wrong-deployment", Scope.WRITE, NOW.plusSeconds(900)))).isEmpty();
        assertThat(observed.create(new CloudLoginIdentity(DEPLOYMENT,
                "stable-user", "admin", Scope.ADMIN, NOW.plusSeconds(900)))).isEmpty();
        assertThat(observed.create(login("duplicate", NOW.plusSeconds(900)))).isPresent();
        assertThat(observed.create(login("duplicate", NOW.plusSeconds(900)))).isEmpty();
        observed.invalidateJwt("early-revocation");
        assertThat(observed.create(login("early-revocation", NOW.plusSeconds(900)))).isEmpty();
        assertThat(rejections).containsExactly(
                CloudAuthenticationObserver.SessionRejection.DEPLOYMENT_MISMATCH,
                CloudAuthenticationObserver.SessionRejection.ADMIN_SCOPE,
                CloudAuthenticationObserver.SessionRejection.DUPLICATE_OR_REVOKED_JTI,
                CloudAuthenticationObserver.SessionRejection.DUPLICATE_OR_REVOKED_JTI);
    }

    @Test
    void exchangeIsUntrustedUntilOnlineValidationThenOnlyMinimalLocalLoginFactsAreStored() {
        List<String> order = new ArrayList<>();
        CloudAuthenticationService authentication = new CloudAuthenticationService((code, cluster) -> {
            order.add("exchange");
            assertThat(cluster).isEqualTo(DEPLOYMENT.clusterId());
            return "raw-cloud-jwt-sentinel";
        }, (jwt, target, audience) -> {
            order.add("sdk-verify");
            assertThat(jwt).isEqualTo("raw-cloud-jwt-sentinel");
            assertThat(target).isEqualTo(DEPLOYMENT);
            assertThat(audience).isEqualTo(AUDIENCE);
            return Optional.of(login("jti-a", NOW.plusSeconds(900)));
        }, sessions);

        CreatedCloudSession created = authentication.exchangeCode("short-code", AUDIENCE);

        assertThat(order).containsExactly("exchange", "sdk-verify");
        assertThat(created.idleExpiresAt()).isEqualTo(NOW.plus(CloudSessionService.IDLE_TTL));
        assertThat(created.absoluteExpiresAt()).isEqualTo(NOW.plus(CloudSessionService.ABSOLUTE_TTL));
        assertThat(created.cookieMaxAge()).isEqualTo(CloudSessionService.ABSOLUTE_TTL);
        assertThat(created.token()).startsWith("tcs_").doesNotContain("raw-cloud-jwt-sentinel");
        assertThat(created.toString()).doesNotContain(created.token());
        CloudSessionRecord saved = store.records.get(new Key(DEPLOYMENT, "jti-a"));
        assertThat(saved.userId()).isEqualTo("stable-user-a");
        assertThat(saved.jwtId()).isEqualTo("jti-a");
        assertThat(saved.secretHash()).isEqualTo("hash-secret");
        assertThat(saved.toString()).doesNotContain("raw-cloud-jwt-sentinel", "hash-secret");
    }

    @Test
    void unverifiedExchangeEmailIsNotStoredWhenTheVerifiedIdentityHasNoEmail() {
        CloudSessionContext context = new CloudSessionContext("org-a", "cluster-a", "Organization", "Cluster",
                "us-east-1", null, null, "other@example.test");
        CloudCodeExchanger exchanger = new CloudCodeExchanger() {
            @Override public String exchange(String code, String cluster) { return "jwt"; }
            @Override public CloudCodeExchangeResult exchangeWithContext(String code, String cluster) {
                return new CloudCodeExchangeResult("jwt", context);
            }
        };
        CloudAuthenticationService authentication = new CloudAuthenticationService(exchanger,
                (jwt, target, audience) -> Optional.of(new CloudLoginIdentity(DEPLOYMENT, "stable-user-a", "org-a",
                        "cluster-a", "jti-a", Scope.WRITE, NOW.plusSeconds(900))), sessions);
        String cookie = authentication.exchangeCode("code", AUDIENCE).token();
        assertThat(authentication.clusterContext(cookie).orElseThrow().userEmail()).isNull();
    }

    @Test
    void verifiedEmailOverridesMismatchedExchangeEmail() {
        CloudSessionContext context = new CloudSessionContext("org-a", "cluster-a", "Organization", "Cluster",
                "us-east-1", null, null, "other@example.test");
        CloudCodeExchanger exchanger = new CloudCodeExchanger() {
            @Override public String exchange(String code, String cluster) { return "jwt"; }
            @Override public CloudCodeExchangeResult exchangeWithContext(String code, String cluster) {
                return new CloudCodeExchangeResult("jwt", context);
            }
        };
        CloudAuthenticationService authentication = new CloudAuthenticationService(exchanger,
                (jwt, target, audience) -> Optional.of(new CloudLoginIdentity(DEPLOYMENT, "stable-user-a", "org-a",
                        "cluster-a", "jti-a", Scope.WRITE, NOW.plusSeconds(900), "verified@example.test")), sessions);
        String cookie = authentication.exchangeCode("code", AUDIENCE).token();
        assertThat(authentication.clusterContext(cookie).orElseThrow().userEmail()).isEqualTo("verified@example.test");
    }

    @Test
    void sessionCreationStoresOnlyVerifiedEmailEvenForDirectCallers() {
        CloudSessionContext context = new CloudSessionContext("org-a", "cluster-a", "Organization", "Cluster",
                "us-east-1", null, null, "untrusted@example.test");
        CloudLoginIdentity identity = new CloudLoginIdentity(DEPLOYMENT, "stable-user-a", "org-a", "cluster-a",
                "jti-direct", Scope.WRITE, NOW.plusSeconds(900), "verified@example.test");
        String cookie = sessions.create(identity, context).orElseThrow().token();
        assertThat(sessions.clusterContext(cookie).orElseThrow().userEmail()).isEqualTo("verified@example.test");
    }

    @Test
    void aRejectedOnlineValidationNeverCreatesALocalSession() {
        CloudAuthenticationService authentication = new CloudAuthenticationService((code, cluster) -> "jwt",
                (jwt, target, audience) -> Optional.empty(), sessions);

        assertThatThrownBy(() -> authentication.exchangeCode("code", AUDIENCE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.UNAUTHENTICATED));
        assertThat(store.records).isEmpty();
    }

    @Test
    void unavailableValidationHasNoSessionSideEffectAndIsNotReplacedByParsedJwtClaims() {
        CloudAuthenticationService authentication = new CloudAuthenticationService((code, cluster) -> "jwt",
                (jwt, target, audience) -> { throw CloudAuthenticationService.unavailable(); }, sessions);
        assertThatThrownBy(() -> authentication.exchangeCode("code", AUDIENCE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.CLOUD_AUTH_UNAVAILABLE));
        assertThat(store.records).isEmpty();
    }

    @Test
    void initialJwtExpiryIsAVerificationWindowNotTheLifetimeOfTheLocalSession() {
        AtomicInteger exchanges = new AtomicInteger();
        AtomicInteger validations = new AtomicInteger();
        CloudAuthenticationService authentication = new CloudAuthenticationService((code, cluster) -> {
            exchanges.incrementAndGet();
            return "jwt";
        }, (jwt, target, audience) -> {
            validations.incrementAndGet();
            return Optional.of(login("jti-a", NOW.plusSeconds(900)));
        }, sessions);
        String cookie = authentication.exchangeCode("code", AUDIENCE).token();

        clock.now = NOW.plusSeconds(16 * 60);
        assertThat(authentication.authenticate(cookie)).contains(new VerifiedToken("stable-user-a", Scope.WRITE));
        assertThat(store.find(DEPLOYMENT, "jti-a").orElseThrow().idleExpiresAt())
                .isEqualTo(NOW.plus(CloudSessionService.ABSOLUTE_TTL));
        clock.now = NOW.plus(java.time.Duration.ofDays(6));
        assertThat(authentication.authenticate(cookie)).isPresent();
        assertThat(store.find(DEPLOYMENT, "jti-a").orElseThrow().idleExpiresAt())
                .isEqualTo(NOW.plus(CloudSessionService.ABSOLUTE_TTL));
        clock.now = NOW.plus(CloudSessionService.ABSOLUTE_TTL);
        assertThat(authentication.authenticate(cookie)).isEmpty();
        assertThat(exchanges.get()).isEqualTo(1);
        assertThat(validations.get()).isEqualTo(1);
    }

    @Test
    void aMissingRequestAudienceIsRejectedBeforeTheOneTimeExchange() {
        AtomicInteger exchanges = new AtomicInteger();
        CloudAuthenticationService authentication = new CloudAuthenticationService((code, cluster) -> {
            exchanges.incrementAndGet();
            return "jwt";
        }, (jwt, target, audience) -> Optional.of(login("jti-a", NOW.plusSeconds(900))), sessions);
        for (String audience : Arrays.asList(null, "", " ")) {
            assertThatThrownBy(() -> authentication.exchangeCode("code", audience))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
        }
        assertThat(exchanges.get()).isZero();
        assertThat(store.records).isEmpty();
    }

    @Test
    void exactlySevenDaysIdleExpiresAndFailureDoesNotReviveOrExtendIt() {
        String cookie = sessions.create(login("jti-a", NOW.plusSeconds(900))).orElseThrow().token();
        clock.now = NOW.plus(CloudSessionService.IDLE_TTL);

        assertThat(sessions.authenticate(cookie)).isEmpty();
        clock.now = NOW.plus(CloudSessionService.IDLE_TTL).plusSeconds(1);
        assertThat(sessions.authenticate(cookie)).isEmpty();
        assertThat(store.find(DEPLOYMENT, "jti-a").orElseThrow().lastUsedAt()).isEqualTo(NOW);
    }

    @Test
    void configuredIdleAndAbsoluteLifetimesEnforceBothSlidingExtensionAndAbsoluteCeiling() {
        CloudSessionService bounded = new CloudSessionService(store, DEPLOYMENT, new TokenSecrets() {
            @Override public GeneratedSecret generate() { return new GeneratedSecret("unused", "secret", "hash-secret"); }
            @Override public String hash(String raw) { return "hash-" + raw; }
            @Override public boolean matches(String raw, String hash) { return hash(raw).equals(hash); }
        }, clock, CloudAuthenticationObserver.NONE, java.time.Duration.ofHours(2), java.time.Duration.ofHours(5));

        CreatedCloudSession created = bounded.create(login("jti-bounded", NOW.plusSeconds(900))).orElseThrow();
        assertThat(created.idleExpiresAt()).isEqualTo(NOW.plus(java.time.Duration.ofHours(2)));
        assertThat(created.absoluteExpiresAt()).isEqualTo(NOW.plus(java.time.Duration.ofHours(5)));
        assertThat(created.cookieMaxAge()).isEqualTo(java.time.Duration.ofHours(5));

        clock.now = NOW.plus(java.time.Duration.ofMinutes(90));
        assertThat(bounded.authenticate(created.token())).isPresent();
        assertThat(store.find(DEPLOYMENT, "jti-bounded").orElseThrow().idleExpiresAt())
                .isEqualTo(NOW.plus(java.time.Duration.ofMinutes(210)));

        clock.now = NOW.plus(java.time.Duration.ofMinutes(200));
        assertThat(bounded.authenticate(created.token())).isPresent();
        assertThat(store.find(DEPLOYMENT, "jti-bounded").orElseThrow().idleExpiresAt())
                .isEqualTo(NOW.plus(java.time.Duration.ofHours(5)));

        clock.now = NOW.plus(java.time.Duration.ofMinutes(299));
        assertThat(bounded.authenticate(created.token())).isPresent();
        assertThat(store.find(DEPLOYMENT, "jti-bounded").orElseThrow().idleExpiresAt())
                .isEqualTo(NOW.plus(java.time.Duration.ofHours(5)));

        clock.now = NOW.plus(java.time.Duration.ofHours(5));
        assertThat(bounded.authenticate(created.token())).isEmpty();
        assertThat(store.find(DEPLOYMENT, "jti-bounded").orElseThrow().lastUsedAt())
                .isEqualTo(NOW.plus(java.time.Duration.ofMinutes(299)));
    }

    @Test
    void invalidCloudSessionLifetimesFailClosed() {
        TokenSecrets secrets = new TokenSecrets() {
            @Override public GeneratedSecret generate() { return new GeneratedSecret("unused", "secret", "hash-secret"); }
            @Override public String hash(String raw) { return "hash-" + raw; }
            @Override public boolean matches(String raw, String hash) { return hash(raw).equals(hash); }
        };
        assertThatThrownBy(() -> new CloudSessionService(store, DEPLOYMENT, secrets, clock,
                CloudAuthenticationObserver.NONE, java.time.Duration.ZERO, java.time.Duration.ofDays(7)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CloudSessionService(store, DEPLOYMENT, secrets, clock,
                CloudAuthenticationObserver.NONE, java.time.Duration.ofDays(7), java.time.Duration.ofSeconds(-1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CloudSessionService(store, DEPLOYMENT, secrets, clock,
                CloudAuthenticationObserver.NONE, java.time.Duration.ofDays(8), java.time.Duration.ofDays(7)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void alreadyExpiredInitialProofWrongDeploymentAndAdminScopeCannotCreateASession() {
        assertThat(sessions.create(login("expired", NOW))).isEmpty();
        assertThat(sessions.create(new CloudLoginIdentity(
                new CloudSessionIdentity(DEPLOYMENT.issuer(), "org-b", "cluster-a"),
                "stable-user-a", "wrong-org", Scope.WRITE, NOW.plusSeconds(900)))).isEmpty();
        assertThat(sessions.create(new CloudLoginIdentity(DEPLOYMENT, "stable-user-a", "admin",
                Scope.ADMIN, NOW.plusSeconds(900)))).isEmpty();
        assertThat(store.records).isEmpty();
    }

    @Test
    void jwtIdInvalidationIsIdempotentExactAndPreventsLateLoginResurrection() {
        String cookieA = sessions.create(login("jti-a", NOW.plusSeconds(900))).orElseThrow().token();
        String cookieB = sessions.create(login("jti-b", NOW.plusSeconds(900))).orElseThrow().token();
        sessions.invalidateJwt("jti-a");
        sessions.invalidateJwt("jti-a");
        assertThat(sessions.authenticate(cookieA)).isEmpty();
        assertThat(sessions.authenticate(cookieB)).isPresent();
        sessions.invalidateJwt("jti-late");
        assertThat(sessions.create(login("jti-late", NOW.plusSeconds(900)))).isEmpty();
    }

    @Test
    void localLogoutIsIdempotentAndDoesNotConsultCloud() {
        String cookie = sessions.create(login("jti-a", NOW.plusSeconds(900))).orElseThrow().token();
        assertThat(sessions.logout(cookie)).isTrue();
        assertThat(sessions.logout(cookie)).isTrue();
        assertThat(sessions.authenticate(cookie)).isEmpty();
        assertThat(sessions.create(login("jti-a", NOW.plusSeconds(900)))).isEmpty();
    }

    @Test
    void rawJwtLocalJwtMachineTokenAndMalformedCookiesAreNeverLocalCloudSessions() {
        String cookie = sessions.create(login("jti-a", NOW.plusSeconds(900))).orElseThrow().token();
        for (String invalid : List.of("raw-jwt", "cyxt_id.secret", "tss_id.secret", "tcs_", "tcs_@@.secret",
                "tcs_am5pLWE=.secret", cookie + ".extra", cookie + " ", cookie.replace("secret", "wrong"))) {
            assertThat(sessions.authenticate(invalid)).as("a credential outside the local cookie contract").isEmpty();
        }
        assertThat(sessions.authenticate(cookie)).isPresent();
    }

    @Test
    void malformedPersistedScopeIsACodedStorageDiagnosticWithoutItsUntrustedValueOrCause() {
        String cookie = sessions.create(login("jti-a", NOW.plusSeconds(900))).orElseThrow().token();
        CloudSessionRecord valid = store.records.get(new Key(DEPLOYMENT, "jti-a"));
        store.records.put(new Key(DEPLOYMENT, "jti-a"), new CloudSessionRecord(DEPLOYMENT, "jti-a",
                valid.secretHash(), valid.userId(), "stored-scope-secret-sentinel", false,
                valid.createdAt(), valid.lastUsedAt(), valid.idleExpiresAt()));
        assertThatThrownBy(() -> sessions.authenticate(cookie))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsEntry("field", "scope");
                    assertThat(failure.toString()).doesNotContain("stored-scope-secret-sentinel");
                    assertThat(failure.getCause()).isNull();
                });
    }

    @Test
    void managedAuthenticationContextReadOnlyDefaultsToCurrentActive() {
        var service = new CloudAuthenticationService((code, cluster) -> { throw new AssertionError("no exchange"); },
                (jwt, target, audience) -> { throw new AssertionError("no JWT refresh"); }, sessions);
        var checks = new AtomicInteger();
        ManagedAuthenticationContext.Provider present = () -> new ManagedAuthenticationContext(service, checks::incrementAndGet);
        assertThat(present.currentReadOnly().service()).isSameAs(service);
        assertThat(checks).hasValue(1);

        ManagedAuthenticationContext.Provider missing = () -> null;
        assertThat(missing.currentReadOnly()).isNull();
    }

    private static CloudLoginIdentity login(String jti, Instant expiry) {
        return new CloudLoginIdentity(DEPLOYMENT, "stable-user-a", jti, Scope.WRITE, expiry);
    }

    private static final class MutableClock extends Clock {
        Instant now = NOW;
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return now; }
    }

    private record Key(CloudSessionIdentity deployment, String jwtId) { }

    private static final class MemoryStore implements CloudSessionStore {
        final Map<Key, CloudSessionRecord> records = new HashMap<>();
        final Set<Key> revoked = new HashSet<>();
        int authentications;

        @Override public boolean create(CloudSessionRecord record) {
            Key key = new Key(record.identity(), record.jwtId());
            return !revoked.contains(key) && records.putIfAbsent(key, record) == null;
        }
        @Override public Optional<CloudSessionRecord> find(CloudSessionIdentity identity, String jti) {
            return Optional.ofNullable(records.get(new Key(identity, jti)));
        }
        @Override public Optional<CloudSessionRecord> authenticate(CloudSessionIdentity identity, String jti,
                String hash, Instant now, Instant expiry) {
            return authenticate(identity, jti, hash, now, expiry, null);
        }
        @Override public Optional<CloudSessionRecord> authenticate(CloudSessionIdentity identity, String jti,
                String hash, Instant now, Instant expiry, Instant createdAfter) {
            authentications++;
            Key key = new Key(identity, jti);
            CloudSessionRecord existing = records.get(key);
            if (existing == null || revoked.contains(key) || !hash.equals(existing.secretHash())
                    || !existing.idleExpiresAt().isAfter(now)) {
                return Optional.empty();
            }
            Instant nextExpiry = expiry;
            if (createdAfter != null) {
                if (!createdAfter.isBefore(now) || !existing.createdAt().isAfter(createdAfter)) {
                    return Optional.empty();
                }
                Instant absoluteExpires = existing.createdAt().plus(java.time.Duration.between(createdAfter, now));
                if (nextExpiry.isAfter(absoluteExpires)) {
                    nextExpiry = absoluteExpires;
                }
            }
            if (existing.idleExpiresAt().isAfter(nextExpiry)) {
                nextExpiry = existing.idleExpiresAt();
            }
            if (createdAfter != null) {
                Instant absoluteExpires = existing.createdAt().plus(java.time.Duration.between(createdAfter, now));
                if (nextExpiry.isAfter(absoluteExpires)) {
                    nextExpiry = absoluteExpires;
                }
            }
            Instant nextUsed = now.isAfter(existing.lastUsedAt()) ? now : existing.lastUsedAt();
            CloudSessionRecord touched = new CloudSessionRecord(identity, jti, hash, existing.userId(), existing.scope(),
                    false, existing.createdAt(), nextUsed, nextExpiry, existing.clusterContext());
            records.put(key, touched);
            return Optional.of(touched);
        }
        @Override public boolean logout(CloudSessionIdentity identity, String jti, String hash, Instant now) {
            Key key = new Key(identity, jti);
            CloudSessionRecord record = records.get(key);
            if (record == null || !hash.equals(record.secretHash())) {
                return false;
            }
            revoked.add(key);
            return true;
        }
        @Override public void invalidate(CloudSessionIdentity identity, String jti, Instant now) {
            revoked.add(new Key(identity, jti));
        }
    }
}
