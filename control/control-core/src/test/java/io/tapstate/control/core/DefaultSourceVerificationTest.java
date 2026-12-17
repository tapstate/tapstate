package io.tapstate.control.core;

import static org.assertj.core.api.Assertions.*;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.spi.store.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.Test;

class DefaultSourceVerificationTest {
    private static final long NOW = 1_790_000_000_000L;
    private static final String URI = "mongodb://user:private-value@localhost:27017/views";
    private static SourceResource source(String uri) {
        return new SourceResource("views", null, "mongodb", Map.of("uri", uri), null, null, null, null);
    }
    private static final class MutableClock extends Clock {
        long now = NOW;
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return Instant.ofEpochMilli(now); }
    }
    private static final class Fixture {
        final MutableClock clock = new MutableClock();
        final AtomicReference<SourceResource> current = new AtomicReference<>(source(URI));
        final Map<String, ConnectionTestResult> saved = new ConcurrentHashMap<>();
        final Map<String, DefaultSourceTestAttempt> attempts = new ConcurrentHashMap<>();
        final ConnectionTestResultStore results = new ConnectionTestResultStore() {
            @Override public void save(ConnectionTestResult result) { saved.put(result.connectionId(), result); }
            @Override public Optional<ConnectionTestResult> find(String id) {
                return attempts.containsKey(id) ? Optional.ofNullable(attempts.get(id).report()) : Optional.ofNullable(saved.get(id));
            }
            @Override public void beginDefaultAttempt(DefaultSourceTestAttempt value) { attempts.put(value.connectionId(), value); }
            @Override public boolean finishDefaultAttempt(DefaultSourceTestAttempt value, boolean timeout) {
                var changed = new AtomicBoolean();
                attempts.computeIfPresent(value.connectionId(), (id, previous) -> {
                    if (!previous.attemptId().equals(value.attemptId()) || previous.state() != DefaultSourceTestAttempt.State.CHECKING) return previous;
                    changed.set(true); return value;
                });
                return changed.get();
            }
            @Override public Optional<DefaultSourceTestAttempt> findDefaultAttempt(String id) { return Optional.ofNullable(attempts.get(id)); }
        };
        final ArtifactStore artifacts = new ArtifactStore() {
            @Override public void saveAll(List<Resource> values) { throw new AssertionError("verification cannot save Source configuration"); }
            @Override public Optional<Resource> get(String id) { return Optional.ofNullable(current.get()).filter(s -> s.id().equals(id)).map(s -> s); }
            @Override public List<Resource> list() { return current.get() == null ? List.of() : List.of(current.get()); }
        };
        final DefaultSourceVerification verification = new DefaultSourceVerification(() -> Optional.ofNullable(current.get()), results, clock);
        final List<AuditRecord> audit = new ArrayList<>();
        ConnectionTestService service(io.tapstate.runtime.probe.ConnectionProbe probe) {
            return new ConnectionTestService(probe, results, new AuditGate(audit::add, clock), null,
                    new SourceConnectionResolver(artifacts), verification);
        }
        ConnectionTestResult result(ConnectionTestResult.Outcome outcome) {
            return new ConnectionTestResult("views", "mongodb", outcome, List.of(), clock.millis());
        }
        void test(ConnectionTestResult.Outcome outcome) { service(ignored -> result(outcome)).test("views", "mongodb", current.get().config(), "admin"); }
    }

    @Test void statusUsesTheAuditedSourceAndRejectsAReportForAnotherConfiguration() {
        var f = new Fixture();
        f.test(ConnectionTestResult.Outcome.PASSED);
        var auditedSource = f.current.getAndSet(null);
        var verification = f.verification;
        assertThat(verification.snapshot(Optional.of(auditedSource)).status()).isEqualTo(DefaultSourceVerification.Status.PASSED);
        assertThat(verification.snapshot(Optional.of(source("mongodb://other.invalid/db"))).status())
                .isEqualTo(DefaultSourceVerification.Status.UNKNOWN);
        assertThat(verification.snapshot(Optional.empty()).status()).isEqualTo(DefaultSourceVerification.Status.UNKNOWN);
    }

    @Test void reportVisibilityTracksAllTerminalStatesAndSuppressesInflightOrUnknownResults() {
        var f = new Fixture();
        assertThat(f.verification.canReadReport("other")).isTrue();
        assertThat(f.verification.canReadReport("views")).isFalse();
        f.test(ConnectionTestResult.Outcome.PASSED);
        assertThat(f.verification.canReadReport("views")).isTrue();
        f.test(ConnectionTestResult.Outcome.FAILED);
        assertThat(f.verification.canReadReport("views")).isTrue();
        f.clock.now += 600_000;
        assertThat(f.verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.EXPIRED);
        assertThat(f.verification.canReadReport("views")).isTrue();
        var config = new ConnectionConfig("views", "mongodb", f.current.get().config());
        try (var attempt = f.verification.begin(config)) {
            assertThat(attempt.deadlineNanos()).isPresent();
            assertThat(f.verification.canReadReport("views")).isFalse();
        }
        assertThat(f.verification.canReadReport("views")).isFalse();
    }

    @Test void aReservedSourceCannotExposeAReportWhenItsDefinitionCannotBeRead() {
        var f = new Fixture(); f.test(ConnectionTestResult.Outcome.PASSED);
        var identity = new DefaultSourceVerification.Execution(new WorkloadOwner("node", UUID.randomUUID().toString()), 1);
        var unavailable = new DefaultSourceVerification(() -> {
            throw new TapstateException(ControlError.STORAGE_UNAVAILABLE, Map.of(), null);
        }, f.results, f.clock, "views", () -> identity, identity::equals, ignored -> false, Duration.ofSeconds(60));
        assertThat(unavailable.managesId("views")).isTrue();
        assertThat(unavailable.canReadReport("views")).isFalse();
        assertThat(unavailable.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.UNKNOWN);
        assertThat(f.results.find("views")).isPresent();
    }

    @Test void aDepartedNodeCannotKeepCertifyingItsLastPersistedReport() {
        var f = new Fixture(); var live = new AtomicBoolean(true);
        var identity = new DefaultSourceVerification.Execution(new WorkloadOwner("node", UUID.randomUUID().toString()), 1);
        var verification = new DefaultSourceVerification(() -> Optional.of(f.current.get()), f.results, f.clock,
                "views", () -> identity, observed -> live.get() && observed.equals(identity), ignored -> false, Duration.ofSeconds(60));
        var service = new ConnectionTestService(ignored -> f.result(ConnectionTestResult.Outcome.PASSED), f.results,
                new AuditGate(f.audit::add, f.clock), null, new SourceConnectionResolver(f.artifacts), verification);
        service.test("views", "mongodb", f.current.get().config(), "admin");
        assertThat(verification.canReadReport("views")).isTrue();
        live.set(false);
        assertThat(verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.UNKNOWN);
        assertThat(verification.canReadReport("views")).isFalse();
        assertThat(f.results.find("views")).isPresent();
    }

    @Test void lateFailureRequiresConfirmedTimeoutCleanupBeforeItCanBecomeFailed() {
        for (boolean released : new boolean[]{false, true}) {
            var f = new Fixture();
            var identity = new DefaultSourceVerification.Execution(new WorkloadOwner("node", UUID.randomUUID().toString()), 1);
            var verification = new DefaultSourceVerification(() -> Optional.of(f.current.get()), f.results, f.clock,
                    "views", () -> identity, identity::equals, ignored -> released, Duration.ofSeconds(60));
            var service = new ConnectionTestService(ignored -> {
                f.clock.now += 60_001; return f.result(ConnectionTestResult.Outcome.FAILED);
            }, f.results, new AuditGate(f.audit::add, f.clock), null, new SourceConnectionResolver(f.artifacts), verification);
            var saved = f.current.get().config();
            if (released) {
                service.test("views", "mongodb", saved, "admin");
                assertThat(verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.FAILED);
                assertThat(verification.canReadReport("views")).isTrue();
            } else {
                assertThatThrownBy(() -> service.test("views", "mongodb", saved, "admin")).isInstanceOf(TapstateException.class);
                assertThat(verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.UNKNOWN);
                assertThat(verification.canReadReport("views")).isFalse();
            }
        }
    }

    @Test void aCompletedFormalTestPublishesItsExactTimeWithoutExposingConfiguration() {
        var f = new Fixture(); f.test(ConnectionTestResult.Outcome.PASSED);
        var status = f.verification.snapshot();
        assertThat(status.status()).isEqualTo(DefaultSourceVerification.Status.PASSED);
        assertThat(status.checkedAt()).isEqualTo(Instant.ofEpochMilli(NOW));
        assertThat(status.validUntil()).isEqualTo(Instant.ofEpochMilli(NOW).plusSeconds(600));
        assertThat(status.toString()).doesNotContain(URI, "private-value");
        assertThat(f.audit).singleElement().satisfies(record -> assertThat(record.operationId()).isEqualTo("connection.test"));
    }
    @Test void aStoredResultWithoutThisRuntimeAssociationIsNotTrusted() {
        var f = new Fixture(); f.test(ConnectionTestResult.Outcome.PASSED);
        var reopened = new DefaultSourceVerification(() -> Optional.of(f.current.get()), f.results, f.clock);
        assertThat(reopened.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.UNKNOWN);
    }
    @Test void testingAnotherConfigurationUnderTheManagedIdCannotCertifyTheStoredTarget() {
        var f = new Fixture(); f.test(ConnectionTestResult.Outcome.PASSED); f.clock.now++;
        assertThatThrownBy(() -> f.service(ignored -> f.result(ConnectionTestResult.Outcome.PASSED))
                .test("views", "mongodb", Map.of("uri", "mongodb://other:27017/wrong"), "admin"))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
                    assertThat(failure.args()).containsOnlyKeys("reason");
                    assertThat(failure.args().get("reason")).isEqualTo("connection settings differ from the stored Source");
                    assertThat(failure.getMessage()).doesNotContain(URI, "mongodb://other:27017/wrong");
                });
        assertThat(f.verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.PASSED);
    }
    @Test void aDifferentInflightConfigurationIsExplainedWithoutReplacingTheOriginalTest() throws Exception {
        var f = new Fixture();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var probes = new AtomicInteger();
        var service = f.service(ignored -> {
            probes.incrementAndGet();
            entered.countDown();
            try {
                if (!release.await(5, TimeUnit.SECONDS)) throw new AssertionError("release missing");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(interrupted);
            }
            return f.result(ConnectionTestResult.Outcome.PASSED);
        });
        try (var executor = Executors.newSingleThreadExecutor()) {
            var original = executor.submit(() -> service.test("views", "mongodb", f.current.get().config(), "admin"));
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(() -> service.test("views", "mongodb",
                        Map.of("uri", "mongodb://different:private-other@localhost/wrong"), "admin"))
                        .isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
                            assertThat(failure.args()).containsOnlyKeys("reason");
                            assertThat(failure.args().get("reason")).isEqualTo("another connection test is using different settings");
                            assertThat(failure.getMessage()).doesNotContain(URI, "private-other");
                        });
                assertThat(probes).hasValue(1);
                assertThat(f.verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.CHECKING);
            } finally {
                release.countDown();
            }
            assertThat(original.get(5, TimeUnit.SECONDS).outcome()).isEqualTo(ConnectionTestReport.Outcome.PASSED);
            assertThat(f.verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.PASSED);
        }
    }
    @Test void unrelatedSourceTestsDoNotReplaceTheManagedTargetObservation() {
        var f = new Fixture(); f.test(ConnectionTestResult.Outcome.PASSED);
        f.service(config -> new ConnectionTestResult(config.id(), config.connectorId(), ConnectionTestResult.Outcome.FAILED, List.of(), NOW))
                .test("other", "mongodb", Map.of("uri", URI), "admin");
        assertThat(f.verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.PASSED);
    }
    @Test void changedOrMissingSourceCannotReuseAnOldPass() {
        var f = new Fixture(); f.test(ConnectionTestResult.Outcome.PASSED);
        f.current.set(source("mongodb://changed:27017/views"));
        assertThat(f.verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.UNKNOWN);
        f.current.set(null);
        assertThat(f.verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.UNKNOWN);
    }
    @Test void aSourceChangeDuringTheProbePreventsPublication() {
        var f = new Fixture();
        assertThatThrownBy(() -> f.service(ignored -> { f.current.set(source("mongodb://changed:27017/views")); return f.result(ConnectionTestResult.Outcome.PASSED); })
                .test("views", "mongodb", f.current.get().config(), "admin")).isInstanceOf(TapstateException.class);
        assertThat(f.verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.UNKNOWN);
    }
    @Test void aThrownRefreshClearsTheOldPassEvenWhenTheStoreStillContainsIt() {
        var f = new Fixture(); f.test(ConnectionTestResult.Outcome.PASSED);
        assertThatThrownBy(() -> f.service(ignored -> {
            assertThat(f.verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.CHECKING);
            throw new TapstateException(ControlError.STORAGE_UNAVAILABLE, Map.of(), null);
        }).test("views", "mongodb", f.current.get().config(), "admin")).isInstanceOf(TapstateException.class);
        assertThat(f.results.find("views")).isEmpty();
        assertThat(f.verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.UNKNOWN);
    }
    @Test void aFailedCheckPublishesFailureAndTheNewTime() {
        var f = new Fixture(); f.test(ConnectionTestResult.Outcome.PASSED); f.clock.now += 1000;
        f.test(ConnectionTestResult.Outcome.FAILED);
        assertThat(f.verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.FAILED);
        assertThat(f.verification.snapshot().checkedAt()).isEqualTo(f.clock.instant());
    }
    @Test void aCheckExpiresWithoutDiscardingItsActualTime() {
        var f = new Fixture(); f.test(ConnectionTestResult.Outcome.PASSED); f.clock.now += 600_000;
        assertThat(f.verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.EXPIRED);
        assertThat(f.verification.snapshot().checkedAt()).isEqualTo(Instant.ofEpochMilli(NOW));
    }
    @Test void aFutureDatedProbeCannotPublishSuccess() {
        var f = new Fixture();
        assertThatThrownBy(() -> f.service(ignored -> new ConnectionTestResult("views", "mongodb", ConnectionTestResult.Outcome.PASSED, List.of(), NOW + 1000))
                .test("views", "mongodb", f.current.get().config(), "admin")).isInstanceOf(TapstateException.class);
        assertThat(f.verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.UNKNOWN);
    }
    @Test void anOlderSuccessfulCompletionCannotReplaceANewerFailure() throws Exception {
        var f = new Fixture(); var entered = new CountDownLatch(1); var release = new CountDownLatch(1);
        try (var executor = Executors.newSingleThreadExecutor()) {
            var old = executor.submit(() -> f.service(ignored -> {
                entered.countDown();
                try { if (!release.await(5, TimeUnit.SECONDS)) throw new AssertionError("release missing"); }
                catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new AssertionError(interrupted); }
                return f.result(ConnectionTestResult.Outcome.PASSED);
            }).test("views", "mongodb", f.current.get().config(), "admin"));
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                f.test(ConnectionTestResult.Outcome.FAILED);
                assertThat(f.verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.FAILED);
            } finally { release.countDown(); }
            assertThatThrownBy(() -> old.get(5, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(TapstateException.class);
            assertThat(f.verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.FAILED);
            f.test(ConnectionTestResult.Outcome.PASSED);
            assertThat(f.verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.PASSED);
        }
    }
    @Test void aFailedAuditDoesNotProbeAndCannotLeaveOldSuccessVisible() {
        var f = new Fixture(); f.test(ConnectionTestResult.Outcome.PASSED);
        var service = new ConnectionTestService(ignored -> { throw new AssertionError("must not probe"); }, f.results,
                new AuditGate(ignored -> { throw new IllegalStateException("audit unavailable"); }, f.clock), null,
                new SourceConnectionResolver(f.artifacts), f.verification);
        assertThatThrownBy(() -> service.test("views", "mongodb", f.current.get().config(), "admin")).isInstanceOf(TapstateException.class);
        assertThat(f.verification.snapshot().status()).isEqualTo(DefaultSourceVerification.Status.UNKNOWN);
    }
}
