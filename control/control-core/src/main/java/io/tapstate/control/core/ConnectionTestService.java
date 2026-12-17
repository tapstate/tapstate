package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.runtime.probe.ConnectionProbe;
import io.tapstate.spi.store.ConnectionConfig;
import io.tapstate.spi.store.ConnectionTestResult;
import io.tapstate.spi.store.ConnectionTestResultStore;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.Map;
import java.util.Objects;
import java.util.function.UnaryOperator;
import java.util.function.Function;

/**
 * The control plane's connection-test verb: it drives the target connection through the runtime probe —
 * the first member of the synchronous control-to-runtime whitelist — records the normalized result as the connection's latest
 * test result, and returns it. The whole operation runs under the audit gate: a connection test is an
 * audited write, so an audit record is written before the probe runs and the operation is refused if that
 * write fails (no audit, no execute).
 *
 * <p>The probe is injected: the runtime supplies the seam implementation, and when the control and runtime
 * roles split the same call travels across instances. The result store keeps only the latest result per
 * connection; who tested when is answered by the audit log, not the result store, so the two never
 * overlap. A probe that cannot run the test at all throws a coded connector-domain failure, which
 * propagates out of here uncaught — no result is stored for a test that never produced one.
 */
public final class ConnectionTestService {

    private java.util.function.Consumer<ConnectionTestResult> publishedResult = ignored -> {};
    private java.util.function.BiFunction<String, AnalyticsContext, RequestedTest> requestedTest;

    public ConnectionTestService onPublishedResult(java.util.function.Consumer<ConnectionTestResult> listener) {
        publishedResult = Objects.requireNonNull(listener);
        return this;
    }

    public ConnectionTestService onRequestedTest(java.util.function.BiFunction<String, AnalyticsRetry, RequestedTest> observer) {
        Objects.requireNonNull(observer);
        requestedTest = (connectorId, context) -> observer.apply(connectorId, context == null ? null : context.retry());
        return this;
    }

    public ConnectionTestService onRequestedTestWithContext(
            java.util.function.BiFunction<String, AnalyticsContext, RequestedTest> observer) {
        requestedTest = Objects.requireNonNull(observer);
        return this;
    }

    public interface RequestedTest {
        void completed(ConnectionTestResult result);
        void refused(TapstateException failure);
        default void failedUnexpectedly() {}
    }

    /** Optional runtime-local observation; it never adds fields to the persisted test report. */
    public interface Observer {
        Attempt begin(ConnectionConfig connection);
        default boolean manages(ConnectionConfig connection) { return false; }
    }
    public interface Attempt extends AutoCloseable {
        Attempt NONE = new Attempt() {
            @Override public void completed(ConnectionTestResult result) {}
            @Override public void close() {}
        };
        void completed(ConnectionTestResult result);
        default java.util.OptionalLong deadlineNanos() { return java.util.OptionalLong.empty(); }
        default ConnectionTestResult publish(ConnectionTestResult result, ConnectionTestResultStore.Publication publication) {
            var published = publication.publish(result);
            completed(published);
            return published;
        }
        @Override void close();
    }

    private final ConnectionProbe probe;
    private final ConnectionTestResultStore resultStore;
    private final AuditGate auditGate;
    private final ConnectorConfigValidator configValidator;
    private final SourceConnectionResolver sourceConnections;
    private final Observer observer;
    private final UnaryOperator<String> testText;
    private final Function<TapstateException, Map<String, Object>> describeRefusal;
    private record Flight(ConnectionConfig connection, CompletableFuture<ConnectionTestResult> result, AtomicBoolean counted) {
        private Flight(ConnectionConfig connection) {
            this(connection, new CompletableFuture<>(), new AtomicBoolean());
        }
    }
    private Flight defaultFlight;

    public ConnectionTestService(
            ConnectionProbe probe, ConnectionTestResultStore resultStore, AuditGate auditGate,
            ConnectorConfigValidator configValidator, SourceConnectionResolver sourceConnections) {
        this(probe, resultStore, auditGate, configValidator, sourceConnections, ignored -> Attempt.NONE);
    }

    public ConnectionTestService(
            ConnectionProbe probe, ConnectionTestResultStore resultStore, AuditGate auditGate,
            ConnectorConfigValidator configValidator, SourceConnectionResolver sourceConnections, Observer observer) {
        this(probe, resultStore, auditGate, configValidator, sourceConnections, observer, UnaryOperator.identity());
    }

    public ConnectionTestService(
            ConnectionProbe probe, ConnectionTestResultStore resultStore, AuditGate auditGate,
            ConnectorConfigValidator configValidator, SourceConnectionResolver sourceConnections, Observer observer,
            UnaryOperator<String> testText) {
        this(probe, resultStore, auditGate, configValidator, sourceConnections, observer, testText, ignored -> Map.of());
    }

    public ConnectionTestService(
            ConnectionProbe probe, ConnectionTestResultStore resultStore, AuditGate auditGate,
            ConnectorConfigValidator configValidator, SourceConnectionResolver sourceConnections, Observer observer,
            UnaryOperator<String> testText, Function<TapstateException, Map<String, Object>> describeRefusal) {
        this.probe = Objects.requireNonNull(probe, "probe");
        this.resultStore = Objects.requireNonNull(resultStore, "resultStore");
        this.auditGate = Objects.requireNonNull(auditGate, "auditGate");
        this.configValidator = configValidator;
        this.sourceConnections = Objects.requireNonNull(sourceConnections, "sourceConnections");
        this.observer = Objects.requireNonNull(observer, "observer");
        this.testText = Objects.requireNonNull(testText, "testText");
        this.describeRefusal = Objects.requireNonNull(describeRefusal, "describeRefusal");
    }

    /**
     * Tests the given connection through the runtime probe under the audit gate, saves the result as the
     * connection's latest, and returns the surface report. {@code connectionId} is the connection's id (the
     * result-store key and the audited resource), {@code connectorId} the connector it configures and
     * {@code settings} its configured values. {@code principal} is the authenticated subject the audit
     * record is attributed to. The stored result keeps the storage-port shape; the returned report is the
     * control ring's own projection, so the faces never reach into the storage ports.
     */
    public ConnectionTestReport test(
            String connectionId, String connectorId, Map<String, Object> settings, String principal) {
        return test(connectionId, connectorId, settings, principal, false, null);
    }

    /** The explicit connection-test verb counts a published result once, including when it joins an internal probe. */
    public ConnectionTestReport testDataSource(String connectionId, String connectorId, Map<String, Object> settings, String principal) {
        return testDataSource(connectionId, connectorId, settings, principal, (AnalyticsContext) null);
    }

    public ConnectionTestReport testDataSource(String connectionId, String connectorId, Map<String, Object> settings,
            String principal, AnalyticsRetry retry) {
        return testDataSource(connectionId, connectorId, settings, principal, AnalyticsContext.of(retry, null));
    }

    public ConnectionTestReport testDataSource(String connectionId, String connectorId, Map<String, Object> settings,
            String principal, AnalyticsContext context) {
        return test(connectionId, connectorId, settings, principal, true, context);
    }

    private ConnectionTestReport test(String connectionId, String connectorId, Map<String, Object> settings,
            String principal, boolean userRequested, AnalyticsContext context) {
        var resolved = sourceConnections.resolveWithSecrets(connectionId, connectorId, settings);
        var config = resolved.config();
        if (!observer.manages(config)) {
            var requested = userRequested && requestedTest != null ? requestedTest.apply(config.connectorId(), context) : null;
            ConnectionTestResult result;
            try {
                result = execute(resolved, principal);
            } catch (RuntimeException failure) {
                reportRequestedTest(requested, null, failure);
                throw failure;
            }
            if (userRequested) reportRequestedTest(requested, result, null);
            return ConnectionTestReport.from(result);
        }
        Flight captured;
        boolean owner;
        synchronized (this) {
            owner = defaultFlight == null;
            if (owner) defaultFlight = new Flight(config);
            captured = defaultFlight;
            if (!captured.connection().equals(config)) throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", "another connection test is using different settings"), null);
        }
        try {
            if (userRequested && requestedTest != null && captured.counted().compareAndSet(false, true)) {
                var requested = requestedTest.apply(config.connectorId(), context);
                captured.result().whenComplete((result, failure) -> reportRequestedTest(requested, result, failure));
            }
            if (owner) captured.result().complete(execute(resolved, principal));
        } catch (RuntimeException | Error failure) {
            if (owner) captured.result().completeExceptionally(failure);
            throw failure;
        } finally {
            if (owner) synchronized (this) { if (defaultFlight == captured) defaultFlight = null; }
        }
        try {
            var result = captured.result().join();
            if (userRequested && captured.counted().compareAndSet(false, true)) publishedResult.accept(result);
            return ConnectionTestReport.from(result);
        } catch (java.util.concurrent.CompletionException failed) {
            if (failed.getCause() instanceof RuntimeException runtime) throw runtime;
            if (failed.getCause() instanceof Error error) throw error;
            throw failed;
        }
    }

    private void reportRequestedTest(RequestedTest attempt, ConnectionTestResult result, Throwable failure) {
        if (result != null) {
            if (attempt == null) publishedResult.accept(result);
            else attempt.completed(result);
        } else if (attempt != null) {
            if (failure instanceof TapstateException refused) attempt.refused(refused);
            else if (failure instanceof RuntimeException) attempt.failedUnexpectedly();
        }
    }

    private ConnectionTestResult execute(SourceConnectionResolver.ResolvedConnection resolved, String principal) {
        ConnectionConfig config = resolved.config();
        List<String> secretValues = resolved.secretValues();
        try (var attempt = observer.begin(config)) {
            if (configValidator != null) {
                configValidator.validate(config.connectorId(), config.settings(), resolved.catalogSnapshot());
            }
            return auditGate.dispatch(
                    ControlOperations.CONNECTION_TEST,
                    new AuditContext(principal, config.id()),
                    () -> {
                        var deadline = attempt.deadlineNanos();
                        var publication = deadline.isPresent() ? null : resultStore.beginOrdinaryTest(config.id());
                        ConnectionTestResult result = deadline.isPresent() ? probe.probeDefault(config, deadline.getAsLong()) : probe.probe(config);
                        ConnectionTestResult safeResult = ConnectionTestResultRedactor.redact(
                                result, secretValues, testText, resolved.sourceId());
                        return attempt.publish(safeResult, publication);
                    });
        } catch (TapstateException failure) {
            TapstateException safe = ConnectionTestResultRedactor.redact(failure, secretValues);
            var diagnostic = ConnectionTestResultRedactor.withSource(describeRefusal.apply(safe), resolved.sourceId(), secretValues);
            throw diagnostic.isEmpty() ? safe : new ConnectionTestRefusal(safe, diagnostic);
        }
    }
}
