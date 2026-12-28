package io.tapstate.adapters.pdk;

import io.tapstate.adapters.pdk.fixture.StopFailureSource;
import io.tapstate.core.common.FailureFact;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.capture.CaptureListener;
import io.tapstate.spi.capture.CaptureStart;
import io.tapstate.spi.capture.SourcePosition;
import io.tapstate.spi.capture.Subscription;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

class CdcStopTest implements CaptureListener {
    private final AtomicInteger opens = new AtomicInteger();
    private final AtomicInteger stops = new AtomicInteger();
    private final AtomicInteger held = new AtomicInteger();
    private final LinkedBlockingQueue<Object> signals = new LinkedBlockingQueue<>();
    private final IllegalStateException refused = new IllegalStateException("private plugin detail");
    private final Supplier<Runnable> acquire = this::acquire;
    private volatile Runnable stopping = () -> { throw refused; };

    private Runnable acquire() {
        opens.incrementAndGet();
        held.incrementAndGet();
        return () -> {
            stops.incrementAndGet();
            stopping.run();
            held.decrementAndGet();
        };
    }

    private volatile Runnable provisioning = () -> {};

    private PdkCapturePort port() throws Exception {
        var ref = VerifiedStopFixture.reference(acquire);
        return new PdkCapturePort(id -> {
            provisioning.run();
            return ref;
        });
    }

    private CaptureConfig config(boolean failRead) {
        return new CaptureConfig("demo", Map.of("acquire", acquire, "failRead", failRead), List.of("t1"));
    }

    private Subscription open(PdkCapturePort port, boolean failRead) {
        return port.cdc(config(failRead), CaptureStart.present(), this);
    }

    @Override public void onBatch(List<Envelope> events, java.util.Optional<SourcePosition> position) {
        signals.add(events.size());
    }

    @Override public void onFailure(FailureFact failure) {
        signals.add(failure);
    }

    private void assertRefused(Subscription subscription) {
        var failure = assertThrows(TapstateException.class, subscription::close);
        assertThat(failure.code()).isEqualTo(ConnectorError.CAPTURE_FAILED);
        assertThat(failure.getCause()).isSameAs(refused);
        assertThat(failure.args().toString()).contains("stop").doesNotContain(refused.getMessage());
        assertThat(held).hasValue(1);
    }

    @Test void onlyExplicitCloseCanRetryTheOriginalStop() throws Exception {
        try (var port = port()) {
            var sub = open(port, false);
            assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            assertRefused(sub);
            stopping = () -> {};
            assertThrows(TapstateException.class, () -> open(port, false));
            assertThat(stops).hasValue(1);
            sub.close();
            sub.close();
            assertThat(opens).hasValue(1);
            assertThat(stops).hasValue(2);
            assertThat(held).hasValue(0);
            try (var replacement = open(port, false)) {
                assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            }
            assertThat(opens).hasValue(2);
            assertThat(stops).hasValue(3);
            assertThat(held).hasValue(0);
            assertThat(signals).isEmpty();
        }
    }

    @ExtendWith(VerifiedStopFixture.RetainedModels.class)
    @Test void anUnverifiedStopCannotReleaseTheOwnerByReturningOnASecondCall() throws Exception {
        var type = StopFailureSource.class;
        var classes = Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
        var ref = new ConnectorRef(List.of(classes), type.getName(), "2.0.8", null);
        try (var port = new PdkCapturePort(id -> ref)) {
            var sub = open(port, false);
            assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            assertRefused(sub);
            stopping = () -> {};
            var repeated = assertThrows(TapstateException.class, sub::close);
            assertThat(repeated.getCause()).isSameAs(refused);
            assertThat(repeated.getMessage()).doesNotContain(refused.getMessage());
            assertThat(repeated.args().get("detail").toString()).doesNotContain("retry");
            assertBlocked(port, config(false));
            assertThat(stops).hasValue(1);
            assertThat(held).hasValue(1);
        }
    }

    @ExtendWith(VerifiedStopFixture.RetainedModels.class)
    @Test void aDifferentReleaseActionCannotBorrowStopRetryApproval() throws Exception {
        var failure = new NoClassDefFoundError("private plugin detail");
        stopping = () -> { throw failure; };
        var ref = VerifiedStopFixture.reference(() -> () -> {});
        try (var port = new PdkCapturePort(id -> ref)) {
            var sub = open(port, false);
            assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            assertThat(assertThrows(LinkageError.class, sub::close)).isSameAs(failure);
            stopping = () -> {};
            assertThat(assertThrows(LinkageError.class, sub::close)).isSameAs(failure);
            assertBlocked(port, config(false));
            assertThat(stops).hasValue(1);
            assertThat(held).hasValue(1);
        }
    }

    @Test void explicitCloseRetriesPluginLinkageFailureAfterPartialCleanup() throws Exception {
        var failure = new NoClassDefFoundError("private plugin detail");
        var firstResource = new AtomicInteger(1);
        stopping = () -> {
            if (firstResource.getAndSet(0) == 1) throw failure;
        };
        try (var port = port()) {
            var sub = open(port, false);
            assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            assertThat(assertThrows(NoClassDefFoundError.class, sub::close)).isSameAs(failure);
            assertThat(firstResource).hasValue(0);
            assertBlocked(port, config(false));
            assertThat(stops).hasValue(1);
            assertThat(held).hasValue(1);
            sub.close();
            sub.close();
            assertThat(opens).hasValue(1);
            assertThat(stops).hasValue(2);
            assertThat(held).hasValue(0);
            try (var replacement = open(port, false)) {
                assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            }
            assertThat(opens).hasValue(2);
            assertThat(held).hasValue(0);
        }
    }

    @Test void persistentPluginLinkageFailureKeepsTheOriginalOwner() throws Exception {
        try (var port = port()) {
            var sub = open(port, false);
            assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            for (int attempt = 1; attempt <= 2; attempt++) {
                var failure = new LinkageError("stop attempt " + attempt);
                stopping = () -> { throw failure; };
                assertThat(assertThrows(LinkageError.class, sub::close)).isSameAs(failure);
                assertBlocked(port, config(false));
                assertThat(stops).hasValue(attempt);
                assertThat(held).hasValue(1);
            }
            assertThat(opens).hasValue(1);
            stopping = () -> {};
            sub.close();
            assertThat(held).hasValue(0);
        }
    }

    @ExtendWith(VerifiedStopFixture.RetainedModels.class)
    @Test void fatalPluginStopErrorDoesNotAuthorizeAnotherAttempt() throws Exception {
        var failure = new OutOfMemoryError("simulated fatal stop");
        stopping = () -> { throw failure; };
        try (var port = port()) {
            var sub = open(port, false);
            assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            assertThat(assertThrows(OutOfMemoryError.class, sub::close)).isSameAs(failure);
            stopping = () -> {};
            assertThat(assertThrows(OutOfMemoryError.class, sub::close)).isSameAs(failure);
            assertBlocked(port, config(false));
            assertThat(stops).hasValue(1);
            assertThat(held).hasValue(1);
        }
    }

    @Test void repeatedStopFailureDoesNotReplaceOrRepeatTheReadFailure() throws Exception {
        try (var port = port()) {
            var sub = open(port, true);
            var read = (FailureFact) signals.poll(5, TimeUnit.SECONDS);
            assertThat(read.publicFailure().code()).isEqualTo(ConnectorError.CAPTURE_FAILED.code());
            assertRefused(sub);
            assertRefused(sub);
            assertThat(read.cause()).hasCauseInstanceOf(IllegalArgumentException.class)
                    .hasRootCauseMessage("original read");
            assertThat(signals).isEmpty();
            assertThat(stops).hasValue(2);
            assertThat(opens).hasValue(1);
            stopping = () -> {};
            sub.close();
            assertThat(held).hasValue(0);
        }
    }

    @Test void anInterruptedWaiterCannotRestartAnInFlightStop() throws Exception {
        var entered = new CountDownLatch(1);
        var allow = new CountDownLatch(1);
        stopping = () -> {
            entered.countDown();
            await(allow);
            throw refused;
        };
        try (var port = port(); var callers = Executors.newSingleThreadExecutor()) {
            var sub = open(port, false);
            assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            var first = callers.submit(() -> assertRefused(sub));
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                Thread.currentThread().interrupt();
                try {
                    var interrupted = assertThrows(TapstateException.class, sub::close);
                    assertThat(Thread.currentThread().isInterrupted()).isTrue();
                    assertThat(interrupted.code()).isEqualTo(ConnectorError.CAPTURE_FAILED);
                    assertThat(interrupted.getCause()).isInstanceOf(InterruptedException.class);
                } finally {
                    Thread.interrupted();
                }
                assertBlocked(port, config(false));
                assertThat(stops).hasValue(1);
            } finally {
                allow.countDown();
            }
            first.get(5, TimeUnit.SECONDS);
            stopping = () -> {};
            sub.close();
            assertThat(stops).hasValue(2);
            assertThat(held).hasValue(0);
        }
    }

    @Test void retryCannotFinishBeforeAnAdmittedCallbackAndWorkerExit() throws Exception {
        var entered = new CountDownLatch(1);
        var allow = new CountDownLatch(1);
        var stopped = new CountDownLatch(1);
        try (var port = port(); var callers = Executors.newSingleThreadExecutor()) {
            var sub = port.cdc(config(false), CaptureStart.present(), (events, pos) -> {
                entered.countDown();
                await(allow);
            });
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                assertRefused(sub);
                stopping = stopped::countDown;
                var retry = callers.submit(sub::close);
                assertThat(stopped.await(3, TimeUnit.SECONDS)).isTrue();
                assertBlocked(port, config(false));
                assertThat(retry).isNotDone();
                assertThat(stops).hasValue(2);
                allow.countDown();
                retry.get(5, TimeUnit.SECONDS);
            } finally {
                allow.countDown();
            }
            sub.close();
            assertThat(stops).hasValue(2);
            assertThat(held).hasValue(0);
        }
    }

    private static void await(CountDownLatch gate) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (gate.getCount() != 0) {
            try {
                if (!gate.await(deadline - System.nanoTime(), TimeUnit.NANOSECONDS)) {
                    throw new AssertionError("fixture was not released");
                }
            } catch (InterruptedException ignored) {
                // Model a callback that remains admitted despite cancellation.
            }
        }
    }

    private void assertBlocked(PdkCapturePort port, CaptureConfig config) {
        var blocked = assertThrows(TapstateException.class, () -> port.cdc(config, CaptureStart.present(), this));
        assertThat(blocked.code()).isEqualTo(ConnectorError.CAPTURE_FAILED);
        assertThat(blocked.args().toString()).contains("stop").doesNotContain(refused.getMessage());
    }

    @Test void closingOneSourceLeavesIndependentSourcesAvailable() throws Exception {
        try (var port = port()) {
            var first = open(port, false);
            assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            assertRefused(first);
            stopping = () -> {};
            var other = new CaptureConfig("demo", Map.of("acquire", acquire, "database", "other"), List.of("t1"));
            try (var independent = port.cdc(other, CaptureStart.present(), this)) {
                assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            }
            assertBlocked(port.withSnapshotPreparation((request, seam, tables) -> {}), config(false));
            assertThat(held).hasValue(1);
            first.close();
            assertThat(held).hasValue(0);
        }
    }

    @Test void sharedNotesFenceTheSameOwnerAcrossPipelineChanges() throws Exception {
        var shared = new io.tapstate.spi.capture.SharedNotes("original", List.of());
        var config = config(false).sharing(shared);
        try (var port = port()) {
            var sub = port.cdc(config, CaptureStart.present(), this);
            assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            assertRefused(sub);
            stopping = () -> {};
            assertBlocked(port, config.at(new io.tapstate.core.model.PipelineNode("other", "input")));
            var other = config.sharing(new io.tapstate.spi.capture.SharedNotes("other", List.of()));
            try (var independent = port.cdc(other, CaptureStart.present(), this)) {
                assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            }
            assertThat(held).hasValue(1);
            sub.close();
            assertThat(held).hasValue(0);
        }
    }

    @Test void aCloseDuringProvisioningPreventsAReplacementFromStarting() throws Exception {
        var entered = new CountDownLatch(1);
        var allow = new CountDownLatch(1);
        try (var port = port(); var callers = Executors.newSingleThreadExecutor()) {
            var sub = open(port, false);
            assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            provisioning = () -> {
                entered.countDown();
                await(allow);
            };
            var opening = callers.submit(() -> assertBlocked(port, config(false)));
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                assertRefused(sub);
            } finally {
                allow.countDown();
            }
            opening.get(5, TimeUnit.SECONDS);
            assertThat(opens).hasValue(1);
            stopping = () -> {};
            sub.close();
            assertThat(held).hasValue(0);
        }
    }

    @Test void closingWhileTheReplacementLoadsStillPreventsWorkerAdmission() throws Exception {
        var loads = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var allow = new CountDownLatch(1);
        var ref = VerifiedStopFixture.reference(acquire, paths -> {
            if (loads.incrementAndGet() == 2) {
                entered.countDown();
                await(allow);
            }
            return ConnectorClassLoader.acquire(paths);
        });
        try (var port = new PdkCapturePort(id -> ref); var callers = Executors.newSingleThreadExecutor()) {
            var sub = open(port, false);
            assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            var opening = callers.submit(() -> assertBlocked(port, config(false)));
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                assertRefused(sub);
            } finally {
                allow.countDown();
            }
            try {
                opening.get(5, TimeUnit.SECONDS);
                assertThat(opens).hasValue(1);
                assertThat(signals).isEmpty();
            } finally {
                stopping = () -> {};
                sub.close();
            }
        }
    }

    private void awaitHostCleanup(PdkCapturePort.HostShutdown host, Runnable stop) throws Exception {
        var workers = new LinkedBlockingQueue<Thread>();
        stopping = () -> {
            workers.add(Thread.currentThread());
            stop.run();
        };
        host.drain().get(5, TimeUnit.SECONDS);
        host.stop(System.nanoTime() + TimeUnit.SECONDS.toNanos(7));
        var worker = workers.poll(7, TimeUnit.SECONDS);
        assertThat(worker).isNotNull();
        worker.join(2000);
        assertThat(worker.isAlive()).isFalse();
        assertThat(stops).hasValue(1);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void aTimedOutWaitDoesNotConsumeALateStopFailure(boolean timeOutFirst) throws Exception {
        var host = new PdkCapturePort.HostShutdown();
        var allowFailure = new CountDownLatch(1);
        var workers = new LinkedBlockingQueue<Thread>();
        stopping = () -> {
            workers.add(Thread.currentThread());
            await(allowFailure);
            throw refused;
        };
        try (var port = port()) {
            host.bind(port);
            var sub = open(port, false);
            assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            host.drain().get(5, TimeUnit.SECONDS);
            host.stop(System.nanoTime());
            var worker = workers.poll(7, TimeUnit.SECONDS);
            try {
                assertThat(worker).isNotNull();
                if (timeOutFirst) {
                    var timeout = assertThrows(TapstateException.class, sub::close);
                    assertThat(timeout.code()).isEqualTo(ConnectorError.CAPTURE_FAILED);
                    assertThat(timeout.getCause()).isInstanceOf(java.util.concurrent.TimeoutException.class);
                }
                assertBlocked(port, config(false));
                assertThat(stops).hasValue(1);
                assertThat(held).hasValue(1);
            } finally {
                allowFailure.countDown();
            }
            worker.join(2000);
            assertThat(worker.isAlive()).isFalse();
            stopping = () -> {};
            // Renew the host budget so a stale deadline cannot mask an early retry.
            host.stop(System.nanoTime() + TimeUnit.SECONDS.toNanos(7));
            assertThat(stops).hasValue(1);
            var observed = org.assertj.core.api.Assertions.catchThrowable(sub::close);
            assertThat(stops).as("stop attempts before reporting the original failure, held=%s", held.get()).hasValue(1);
            assertThat(observed).isInstanceOfSatisfying(TapstateException.class, failure -> {
                assertThat(failure.code()).isEqualTo(ConnectorError.CAPTURE_FAILED);
                assertThat(failure.getCause()).isSameAs(refused);
                assertThat(failure.args().toString()).contains("stop").doesNotContain(refused.getMessage());
                assertThat(failure.getMessage()).doesNotContain(refused.getMessage());
            });
            assertBlocked(port, config(false));
            assertThat(held).hasValue(1);
            sub.close();
            sub.close();
            assertThat(opens).hasValue(1);
            assertThat(stops).hasValue(2);
            assertThat(held).hasValue(0);
        }
    }

    @Test void firstExplicitCloseReportsTheCompletedHostStopFailureBeforeRetry() throws Exception {
        var host = new PdkCapturePort.HostShutdown();
        var config = config(false);
        try (var port = port()) {
            host.bind(port);
            var sub = port.cdc(config, CaptureStart.present(), this);
            assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            awaitHostCleanup(host, () -> { throw refused; });
            // A retry would now succeed, so it must not hide the completed failure.
            stopping = () -> {};
            assertBlocked(port, config);
            var failure = assertThrows(TapstateException.class, sub::close);
            assertThat(failure.code()).isEqualTo(ConnectorError.CAPTURE_FAILED);
            assertThat(failure.getCause()).isSameAs(refused);
            assertThat(failure.args()).containsOnlyKeys("connector", "detail").containsEntry("connector", "demo");
            assertThat(failure.args().get("detail").toString()).contains("stop").doesNotContain(refused.getMessage());
            assertThat(failure.getMessage()).doesNotContain(refused.getMessage());
            assertBlocked(port, config);
            assertThat(opens).hasValue(1);
            assertThat(stops).hasValue(1);
            assertThat(held).hasValue(1);
            sub.close();
            assertThat(stops).hasValue(2);
            assertThat(held).hasValue(0);
            sub.close();
            assertThat(opens).hasValue(1);
            assertThat(stops).hasValue(2);
            assertThat(held).hasValue(0);
            assertThat(signals).isEmpty();
        }
    }

    @Test void firstExplicitCloseReportsHostTrustCleanupFailureBeforeRetryingOnlyTrust() throws Exception {
        var host = new PdkCapturePort.HostShutdown();
        var material = new LinkedBlockingQueue<String>();
        String pem;
        try (var fixture = CdcStopTest.class.getResourceAsStream("/tls/ca.pem")) {
            pem = new String(java.util.Objects.requireNonNull(fixture).readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        }
        var config = new CaptureConfig("mongodb", Map.of("tlsCaPem", pem, "acquire", acquire,
                "material", material), List.of("t1"));
        try (var port = port()) {
            host.bind(port);
            var sub = port.cdc(config, CaptureStart.present(), this);
            assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            var supplied = Path.of(material.remove());
            assertThat(Files.isSymbolicLink(supplied)).isFalse();
            assertThat(Files.isSymbolicLink(supplied.getParent())).isFalse();
            var ca = supplied.toRealPath();
            var directory = ca.getParent();
            // A fork can override java.io.tmpdir after NIO has selected its default directory.
            var probe = Files.createTempDirectory("cdc-trust-root-");
            try {
                assertThat(directory.getParent()).isEqualTo(probe.toRealPath().getParent());
            } finally {
                Files.delete(probe);
            }
            assertThat(directory.getFileName().toString()).startsWith("tapstate-connector-trust-");
            assertThat(ca.getFileName().toString()).isEqualTo("ca.pem");
            var blocker = Files.createFile(directory.resolve("held"));
            try {
                awaitHostCleanup(host, () -> {});
                assertThat(ca).doesNotExist();
                assertThat(held).hasValue(0);
                assertBlocked(port, config);
            } finally {
                Files.delete(blocker);
            }
            var failure = assertThrows(TapstateException.class, sub::close);
            assertThat(failure.code()).isEqualTo(ConnectorError.TLS_MATERIAL_CLEANUP_FAILED);
            assertThat(failure.args()).containsOnlyKeys("connector").containsEntry("connector", "mongodb");
            assertThat(failure.getMessage()).doesNotContain(directory.toString(), "BEGIN CERTIFICATE");
            assertThat(directory).exists();
            assertBlocked(port, config);
            assertThat(stops).hasValue(1);
            sub.close();
            assertThat(directory).doesNotExist();
            assertThat(stops).hasValue(1);
            sub.close();
            assertThat(opens).hasValue(1);
            assertThat(stops).hasValue(1);
            assertThat(held).hasValue(0);
            assertThat(signals).isEmpty();
        }
    }

    @Test void retryAfterTrustCleanupFailureDoesNotStopThePluginAgain() throws Exception {
        var material = new LinkedBlockingQueue<String>();
        String pem;
        try (var fixture = CdcStopTest.class.getResourceAsStream("/tls/ca.pem")) {
            pem = new String(java.util.Objects.requireNonNull(fixture).readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        }
        var config = new CaptureConfig("mongodb", Map.of("tlsCaPem", pem, "acquire", acquire,
                "material", material), List.of("t1"));
        stopping = () -> {};
        try (var port = port()) {
            var sub = port.cdc(config, CaptureStart.present(), this);
            assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            var ca = Path.of(material.remove());
            var directory = ca.getParent();
            assertThat(ca.getFileName().toString()).isEqualTo("ca.pem");
            assertThat(directory.getFileName().toString()).startsWith("tapstate-connector-trust-");
            var blocker = Files.createFile(directory.resolve("held"));
            try {
                var failure = assertThrows(TapstateException.class, sub::close);
                assertThat(failure.code()).isEqualTo(ConnectorError.TLS_MATERIAL_CLEANUP_FAILED);
                assertThat(failure.args()).containsOnlyKeys("connector").containsEntry("connector", "mongodb");
                assertThat(ca).doesNotExist();
                assertThat(directory).exists();
                assertBlocked(port, config);
                assertThat(stops).hasValue(1);
            } finally {
                Files.delete(blocker);
            }
            sub.close();
            sub.close();
            assertThat(directory).doesNotExist();
            assertThat(stops).hasValue(1);
            try (var replacement = port.cdc(config, CaptureStart.present(), this)) {
                assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
            }
            assertThat(stops).hasValue(2);
        }
    }
    private PdkCapturePort unverifiedPort(Runnable loading) throws Exception {
        var type = StopFailureSource.class;
        var classes = Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
        var ref = new ConnectorRef(List.of(classes), type.getName(), "2.0.8", null, null, null, false, paths -> {
            loading.run();
            return ConnectorClassLoader.acquire(paths);
        });
        return new PdkCapturePort(id -> ref);
    }

    private void refusePreparation(PdkCapturePort port) {
        var original = new TapstateException(io.tapstate.spi.store.IoError.SRS_MODEL_UNAVAILABLE,
                Map.of("chain", "original", "table", "t1", "version", "0"), null);
        var preparing = port.withStreamPreparation(actual -> { throw original; });
        assertThat(assertThrows(TapstateException.class, () -> open(preparing, false))).isSameAs(original);
        assertThat(original.getSuppressed()).singleElement().isInstanceOf(TapstateException.class);
        assertThat(held).hasValue(1);
        assertThat(stops).hasValue(1);
        stopping = () -> {};
    }

    @ExtendWith(VerifiedStopFixture.RetainedModels.class)
    @Test void aRefusedPreflightLeavesIndependentSourcesAvailable() throws Exception {
        var port = unverifiedPort(() -> {});
        refusePreparation(port);
        var other = new CaptureConfig("demo", Map.of("acquire", acquire, "database", "other"), List.of("t1"));
        try (var independent = port.cdc(other, CaptureStart.present(), this)) {
            assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
        }
        assertThat(held).hasValue(1);
        var blocked = assertThrows(TapstateException.class, () -> open(port, false));
        assertThat(blocked.code()).isEqualTo(ConnectorError.CAPTURE_FAILED);
        assertThat(blocked.getCause()).isSameAs(refused);
        assertThat(blocked.args().toString()).contains("preflight").doesNotContain(refused.getMessage());
        assertThrows(TapstateException.class, port::close);
        assertThat(stops).hasValue(2);
    }

    @ExtendWith(VerifiedStopFixture.RetainedModels.class)
    @Test void aRefusedPreflightFencesTheSameOwnerAlreadyLoading() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var loads = new AtomicInteger();
        var port = unverifiedPort(() -> {
            if (loads.incrementAndGet() == 1) {
                entered.countDown();
                await(release);
            }
        });
        try (var callers = Executors.newSingleThreadExecutor()) {
            var replacement = callers.submit(() -> {
                try (var unexpected = open(port, false)) {
                    assertThat(signals.poll(5, TimeUnit.SECONDS)).isEqualTo(1);
                    throw new AssertionError("replacement delivered");
                } catch (TapstateException blocked) {
                    assertThat(blocked.code()).isEqualTo(ConnectorError.CAPTURE_FAILED);
                    return null;
                }
            });
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                refusePreparation(port);
            } finally {
                release.countDown();
            }
            replacement.get(5, TimeUnit.SECONDS);
        }
        assertThat(opens).hasValue(1);
        assertThat(signals).isEmpty();
        assertThrows(TapstateException.class, port::close);
        assertThat(stops).hasValue(1);
        assertThat(held).hasValue(1);
    }

}
