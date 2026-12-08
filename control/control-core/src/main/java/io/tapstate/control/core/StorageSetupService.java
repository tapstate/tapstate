package io.tapstate.control.core;

import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageBindingCommit;
import io.tapstate.spi.store.StorageBindingStore;
import io.tapstate.spi.store.StorageConnectionProbe;
import io.tapstate.spi.store.StorageSetupScope;
import io.tapstate.spi.store.StorageSetupStateStore;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

/** One installation's tests and original binding publication, independent from business assembly. */
public final class StorageSetupService {
    public enum Layer { CONFIG, CACHE, MASTER }
    public static final String CA_BUNDLE_FIELD = "tlsCaPem";
    public static final Duration TEST_LIFETIME = Duration.ofMinutes(10);
    public record Candidate(StorageBinding.Connection configuration, StorageBinding.Connection cache,
            StorageBinding.Connection master) {
        public Candidate {
            Objects.requireNonNull(cache, "cache");
            Objects.requireNonNull(master, "master");
        }
        StorageBinding.Connection connection(Layer layer) {
            return switch (layer) { case CONFIG -> configuration; case CACHE -> cache; case MASTER -> master; };
        }
        @Override public String toString() { return "StorageCandidate[redacted]"; }
    }
    public record ConnectorIdentity(String artifactHash, String specHash) {
        public ConnectorIdentity {
            if (artifactHash == null || !artifactHash.matches("[0-9a-f]{64}") || specHash == null || !specHash.matches("[0-9a-f]{64}"))
                throw new IllegalArgumentException("a formal connector identity requires artifact and spec hashes");
        }
    }
    /** Uses the registered connector and the complete normalized TLS input, with request-owned probe resources. */
    public interface DefaultTarget {
        ConnectorIdentity identity(StorageBinding.Connection master);
        SourceResource definition(StorageBinding.Connection master, String sourceId);
        void test(StorageBinding.Connection master, SourceResource source, ConnectorIdentity original);
    }
    /** The installation owner hands CONFIG over only after the original three layer proofs pass. */
    public interface ConfigurationPreparation {
        void prepare(StorageSetupScope expected, Candidate tested, Runnable requireCurrent);
    }
    private static final long CACHE_PING_WARNING_MS = warningThreshold("tapstate.storage.cache-preflight.ping-warning-ms", 5L);
    private static final long CACHE_WRITE_WARNING_MS = warningThreshold("tapstate.storage.cache-preflight.write-warning-ms", 50L);
    public enum CacheProfileStatus { PASSED, SLOW, INSUFFICIENT_PING, ROLLBACK_UNCONFIRMED }
    public record CacheAssessment(StorageConnectionProbe.CacheProfile measurement, CacheProfileStatus status, Instant sampledAt,
            boolean pingSlow, boolean writeSlow, long pingWarningMs, long writeWarningMs) {}
    public record TestResult(Layer layer, String testStamp, Instant expiresAt, List<String> checks, CacheAssessment profile) {
        public TestResult { checks = List.copyOf(checks); }
    }
    public record Status(StorageBinding.Mode mode, String clusterId, String operationId, long generation,
            StorageSetupStateStore.Phase setupPhase, long bindingVersion) {}
    private record Prepared(Candidate candidate, SourceResource target, ConnectorIdentity connector, String hash) {}
    private record Tested(StorageSetupScope scope, String hash, String token, Instant checkedAt, Instant expiresAt,
            boolean slow) {}
    private record Proofs(Map<Layer,String> stamps, boolean confirmSlowCache) {}

    private final StorageBinding.Mode mode;
    private final StorageBindingStore bindings;
    private final StorageSetupStateStore states;
    private final StorageConnectionProbe probe;
    private final DefaultTarget target;
    private final Supplier<Optional<StorageBinding.Connection>> configuration;
    private final AuditGate audit;
    private final Clock clock;
    private final Runnable operationActive;
    private final java.util.function.Consumer<StorageBindingCommit> continuation;
    // Bounded to the one original installation operation and three layer proofs. No credential is persisted here.
    private final EnumMap<Layer,Tested> tests = new EnumMap<>(Layer.class);
    private StorageBindingCommit pending;
    private final java.util.function.Function<Supplier<Status>,Status> commitOwner;
    private final ConfigurationPreparation configurationPreparation;
    private final StorageInitializationProgress progress;

    public StorageSetupService(StorageBinding.Mode mode, StorageBindingStore bindings, StorageSetupStateStore states,
            StorageConnectionProbe probe, DefaultTarget target, Supplier<Optional<StorageBinding.Connection>> configuration,
            AuditGate audit, Clock clock, Runnable operationActive) {
        this(mode, bindings, states, probe, target, configuration, audit, clock, operationActive, committed -> {});
    }

    public StorageSetupService(StorageBinding.Mode mode, StorageBindingStore bindings, StorageSetupStateStore states,
            StorageConnectionProbe probe, DefaultTarget target, Supplier<Optional<StorageBinding.Connection>> configuration,
            AuditGate audit, Clock clock, Runnable operationActive,
            java.util.function.Consumer<StorageBindingCommit> continuation) {
        this(mode, bindings, states, probe, target, configuration, audit, clock, operationActive, continuation, Supplier::get);
    }

    public StorageSetupService(StorageBinding.Mode mode, StorageBindingStore bindings, StorageSetupStateStore states,
            StorageConnectionProbe probe, DefaultTarget target, Supplier<Optional<StorageBinding.Connection>> configuration,
            AuditGate audit, Clock clock, Runnable operationActive,
            java.util.function.Consumer<StorageBindingCommit> continuation, java.util.function.Function<Supplier<Status>,Status> commitOwner) {
        this(mode, bindings, states, probe, target, configuration, audit, clock, operationActive, continuation, commitOwner,
                (expected, tested, active) -> {});
    }

    public StorageSetupService(StorageBinding.Mode mode, StorageBindingStore bindings, StorageSetupStateStore states,
            StorageConnectionProbe probe, DefaultTarget target, Supplier<Optional<StorageBinding.Connection>> configuration,
            AuditGate audit, Clock clock, Runnable operationActive, java.util.function.Consumer<StorageBindingCommit> continuation,
            java.util.function.Function<Supplier<Status>,Status> commitOwner, ConfigurationPreparation configurationPreparation) {
        this(mode, bindings, states, probe, target, configuration, audit, clock, operationActive, continuation,
                commitOwner, configurationPreparation, null);
    }

    public StorageSetupService(StorageBinding.Mode mode, StorageBindingStore bindings, StorageSetupStateStore states,
            StorageConnectionProbe probe, DefaultTarget target, Supplier<Optional<StorageBinding.Connection>> configuration,
            AuditGate audit, Clock clock, Runnable operationActive, java.util.function.Consumer<StorageBindingCommit> continuation,
            java.util.function.Function<Supplier<Status>,Status> commitOwner, ConfigurationPreparation configurationPreparation,
            StorageInitializationProgress progress) {
        this.mode = Objects.requireNonNull(mode, "mode"); this.bindings = Objects.requireNonNull(bindings, "bindings");
        this.states = Objects.requireNonNull(states, "states"); this.probe = Objects.requireNonNull(probe, "probe");
        this.target = Objects.requireNonNull(target, "target"); this.configuration = Objects.requireNonNull(configuration, "configuration");
        this.audit = Objects.requireNonNull(audit, "audit"); this.clock = Objects.requireNonNull(clock, "clock");
        this.operationActive = Objects.requireNonNull(operationActive, "operationActive");
        this.continuation = Objects.requireNonNull(continuation, "continuation");
        this.commitOwner = Objects.requireNonNull(commitOwner, "commitOwner");
        this.configurationPreparation = Objects.requireNonNull(configurationPreparation, "configurationPreparation");
        this.progress = progress;
    }

    /** The caller guard is established by the server's existing Cloud identity or OP management capability. */
    public TestResult test(StorageSetupScope expected, Runnable active, Candidate candidate, Layer layer) {
        return test(expected, active, candidate, layer, false);
    }

    public synchronized TestResult test(StorageSetupScope expected, Runnable active, Candidate candidate, Layer layer,
            boolean supportsCacheProfile) {
        operationActive.run(); active.run();
        if (layer != Layer.CACHE) throw new TapstateException(ControlError.MALFORMED_REQUEST, Map.of(), null);
        StorageBinding.Connection cache;
        try {
            cache = probe.normalize(localCandidate(candidate).cache());
        } catch (TapstateException refused) {
            requireSetup(expected, active);
            revokeCacheProof(expected);
            throw refused;
        }
        var view = states.guardedBy(active).requireCurrentView(expected, StorageSetupStateStore.Purpose.SETUP);
        revokeCacheProof(expected);
        var bound = view.status().phase() == StorageSetupStateStore.Phase.STORAGE_BOUND
                ? view.binding() : Optional.<StorageBinding>empty();
        boolean existingCache = bound.isPresent() && sameOperation(bound.get().setup(), expected) && bound.get().cache().equals(cache);
        CacheAssessment profile = null;
        if (existingCache) {
            try { probe.test(cache); } catch (TapstateException refused) { throw testFailed(expected, layer, refused); }
        } else {
            var measurement = testCache(expected, cache, true).profile();
            if (measurement != null) profile = assess(measurement);
        }
        requireSetup(expected, active);
        var checks = existingCache ? List.of("transactional-crud", "index-permissions")
                : List.of("transactional-crud", "index-permissions", "cache-database-empty");
        boolean slow = profile != null && profile.status() == CacheProfileStatus.SLOW;
        if (profile != null && profile.status() != CacheProfileStatus.PASSED) {
            if (!supportsCacheProfile) {
                var error = switch (profile.status()) {
                    case SLOW -> ControlError.STORAGE_CACHE_PROFILE_REFRESH_REQUIRED;
                    case INSUFFICIENT_PING -> ControlError.STORAGE_CACHE_PING_INSUFFICIENT;
                    case ROLLBACK_UNCONFIRMED -> ControlError.STORAGE_CACHE_ROLLBACK_UNCONFIRMED;
                    case PASSED -> throw new IllegalStateException("A passed measurement has no refusal");
                };
                throw new TapstateException(error, Map.of(), null);
            }
            if (!slow) return new TestResult(layer, null, null, List.of(), profile);
        }
        String stamp = UUID.randomUUID().toString();
        Instant checkedAt = clock.instant();
        Instant expires = checkedAt.plus(TEST_LIFETIME);
        tests.put(layer, new Tested(expected, cacheHash(cache), stamp, checkedAt, expires, slow));
        return new TestResult(layer, stamp, expires, checks, supportsCacheProfile ? profile : null);
    }

    private void revokeCacheProof(StorageSetupScope expected) {
        var previousTest = tests.get(Layer.CACHE);
        if (previousTest != null && previousTest.scope().equals(expected)) tests.remove(Layer.CACHE);
    }

    private CacheAssessment assess(StorageConnectionProbe.CacheProfile profile) {
        var write = profile.write();
        var ping = profile.ping();
        boolean pingSlow = ping != null && ping.medianNanos() != null && ping.medianNanos() / 1_000_000.0 > CACHE_PING_WARNING_MS;
        boolean writeSlow = write != null && write.elapsedNanos() / 1_000_000.0 > CACHE_WRITE_WARNING_MS;
        var status = profile.rollback() != null ? CacheProfileStatus.ROLLBACK_UNCONFIRMED
                : ping == null || ping.samples() < ping.minimum() ? CacheProfileStatus.INSUFFICIENT_PING
                : pingSlow || writeSlow ? CacheProfileStatus.SLOW : CacheProfileStatus.PASSED;
        return new CacheAssessment(profile, status, clock.instant(), pingSlow, writeSlow, CACHE_PING_WARNING_MS, CACHE_WRITE_WARNING_MS);
    }

    private static long warningThreshold(String property, long defaultValue) {
        long millis = Long.getLong(property, defaultValue);
        if (millis < 0) throw new IllegalArgumentException(property + " must be a non-negative number of milliseconds");
        return millis;
    }

    /** Binding is durable before runtime activation. A lost HTTP response never discards its original first-cache invocation. */
    public Status commit(String subject, StorageSetupScope expected, Runnable active,
            Candidate candidate, Map<Layer,String> stamps) {
        return commit(subject, expected, active, candidate, stamps, false);
    }

    public synchronized Status commit(String subject, StorageSetupScope expected, Runnable active,
            Candidate candidate, Map<Layer,String> stamps, boolean confirmSlowCache) {
        return commitOwner.apply(() -> {
            try { return commitOwned(subject, expected, active, candidate, new Proofs(stamps, confirmSlowCache)); }
            catch (RuntimeException | Error failure) {
                if (progress != null) progress.failed(expected, failure);
                throw failure;
            }
        });
    }

    private Status commitOwned(String subject, StorageSetupScope expected, Runnable active, Candidate candidate, Proofs proofs) {
        active.run();
        Prepared prepared = prepare(candidate);
        prepareLocalConfiguration(expected, active, prepared, proofs);
        requireInstalledConfiguration(prepared.candidate().configuration());
        var guarded = bindings.guardedBy(active);
        Optional<StorageBinding> previous = guarded.load();
        if (progress != null && previous.isPresent()) progress.begin(expected, 1, false);
        if (previous.isEmpty()) verifyFirstBinding(expected, active, prepared, proofs);
        Runnable writeGuard = bindingWriteGuard(previous, expected, active, prepared, proofs);
        audit.dispatch(ControlOperations.STORAGE_SETUP_COMMIT, new AuditContext(subject, expected.operationId()),
                () -> commitBinding(expected, prepared, writeGuard));
        if (progress != null) progress.completed(expected, StorageInitializationProgress.Stage.SAVE_SETTINGS);
        // The committed operation owns continuation even if the HTTP request or its test stamps expire.
        continuation.accept(pending);
        Status result = status(expected, operationActive);
        // Completing Cloud setup deliberately retires this request's temporary credential. Only its
        // secret-free completion receipt may return; no later request inherits that authorization.
        if (result.setupPhase() != StorageSetupStateStore.Phase.COMPLETE) active.run();
        return result;
    }

    private void prepareLocalConfiguration(StorageSetupScope expected, Runnable active, Prepared prepared,
            Proofs proofs) {
        if (mode != StorageBinding.Mode.OP || states.load().phase() != StorageSetupStateStore.Phase.LOCAL_SETUP) return;
        requireSetup(expected, active);
        requireTests(expected, prepared, proofs);
        beginSetupProgress(expected);
        for (Layer layer : List.of(Layer.CONFIG, Layer.CACHE))
            testLayer(expected, prepared.candidate().connection(layer), layer);
        requireSetup(expected, active);
        configurationPreparation.prepare(expected, prepared.candidate(), active);
    }

    private void verifyFirstBinding(StorageSetupScope expected, Runnable active, Prepared prepared,
            Proofs proofs) {
        requireSetup(expected, active);
        requireTests(expected, prepared, proofs);
        beginSetupProgress(expected);
        for (Layer layer : List.of(Layer.CONFIG, Layer.CACHE)) {
            testLayer(expected, prepared.candidate().connection(layer), layer);
            if (progress != null) progress.checked(expected, layer);
        }
    }

    private void beginSetupProgress(StorageSetupScope expected) {
        if (progress == null) return;
        var verifiedChecks = new EnumMap<Layer, Instant>(Layer.class);
        verifiedChecks.put(Layer.CACHE, tests.get(Layer.CACHE).checkedAt());
        progress.begin(expected, 0, false, verifiedChecks);
    }

    private Runnable bindingWriteGuard(Optional<StorageBinding> previous, StorageSetupScope expected,
            Runnable active, Prepared prepared, Proofs proofs) {
        if (previous.isPresent()) return active;
        return () -> requireFreshBindingWrite(expected, active, prepared, proofs);
    }

    private void requireFreshBindingWrite(StorageSetupScope expected, Runnable active, Prepared prepared,
            Proofs proofs) {
        requireSetup(expected, active);
        requireTests(expected, prepared, proofs);
        if (!prepared.connector().equals(target.identity(prepared.candidate().master()))) throw testsRequired();
    }

    private StorageBinding commitBinding(StorageSetupScope expected, Prepared prepared, Runnable writeGuard) {
        StorageBindingCommit result = bindings.guardedBy(operationActive).commitWithFirstCache(expected, mode,
                prepared.candidate().cache(), prepared.target(), writeGuard);
        retainPending(result);
        return result.binding();
    }

    private void retainPending(StorageBindingCommit result) {
        if (pending == null || result.firstCreation().isPresent() || !pending.binding().equals(result.binding())
                || !pending.preparation().equals(result.preparation())) pending = result;
    }

    private void testLayer(StorageSetupScope expected, StorageBinding.Connection connection, Layer layer) {
        if (layer == Layer.CACHE) {
            testCache(expected, connection, false);
            return;
        }
        try {
            probe.test(connection);
        } catch (TapstateException refused) {
            throw testFailed(expected, layer, refused);
        }
    }

    private StorageConnectionProbe.CacheTestResult testCache(StorageSetupScope expected,
            StorageBinding.Connection connection, boolean measure) {
        StorageConnectionProbe.CacheTestResult result;
        try {
            result = measure ? probe.profileCache(connection) : probe.testCache(connection);
        } catch (TapstateException refused) {
            throw testFailed(expected, Layer.CACHE, refused);
        }
        var profile = result.profile();
        if (profile != null && profile.failure() != null) logTestFailure(expected, Layer.CACHE, profile.failure());
        if (result.empty()) return result;
        String suggestion = result.suggestedDatabase();
        if (suggestion == null) {
            throw new TapstateException(ControlError.STORAGE_CACHE_DATABASE_OCCUPIED,
                    Map.of("database", connection.database()), null);
        }
        throw new TapstateException(ControlError.STORAGE_CACHE_DATABASE_OCCUPIED_SUGGESTED,
                Map.of("database", connection.database(), "suggestedDatabase", suggestion), null);
    }

    private static TapstateException testFailed(StorageSetupScope expected, Layer layer, TapstateException refused) {
        logTestFailure(expected, layer, refused);
        return new TapstateException(ControlError.STORAGE_TEST_FAILED,
                Map.of("layer", layer.name(), "causeCode", refused.code().code()), null);
    }

    private static void logTestFailure(StorageSetupScope expected, Layer layer, TapstateException refused) {
        String evidence = refused instanceof io.tapstate.spi.store.StorageProbeFailure probe ? probe.evidence() : "step=UNAVAILABLE";
        String operationId = expected.operationId().matches("[A-Za-z0-9][A-Za-z0-9._:-]{0,127}")
                ? expected.operationId() : "unavailable";
        System.getLogger(StorageSetupService.class.getName()).log(System.Logger.Level.WARNING,
                "Storage test failed [operationId=" + operationId + " generation=" + expected.generation()
                        + " layer=" + layer + " code=" + ControlError.STORAGE_TEST_FAILED.code()
                        + " causeCode=" + refused.code().code() + " " + evidence + "]");
    }

    /** Retries only the saved original activation; it accepts no replacement connection settings. */
    public synchronized Status activate(String subject, StorageSetupScope expected, Runnable active, long bindingVersion) {
        active.run();
        var status = states.guardedBy(active).load();
        var binding = bindings.guardedBy(active).load().orElseThrow(StorageSetupService::unavailable);
        if (!status.scope().equals(expected) || !sameOperation(binding.setup(), expected)
                || binding.bindingVersion() != bindingVersion) throw conflict();
        if (status.phase() != StorageSetupStateStore.Phase.STORAGE_BOUND && status.phase() != StorageSetupStateStore.Phase.COMPLETE) throw unavailable();
        var preparation = bindings.guardedBy(active).cachePreparation().orElseThrow(StorageSetupService::unavailable);
        var original = pending != null ? pending : new StorageBindingCommit(binding, preparation, Optional.empty());
        if (!original.binding().equals(binding) || !original.preparation().equals(preparation)) throw conflict();
        audit.dispatch(ControlOperations.STORAGE_SETUP_ACTIVATE, new AuditContext(subject, expected.operationId()), () -> {
            active.run(); continuation.accept(original); return original.binding();
        });
        return status(expected, operationActive);
    }

    /** Internal operation ownership only; no frontend serializes this grant or takes ownership per HTTP request. */
    public synchronized Optional<StorageBindingCommit> pending(StorageSetupScope original, Runnable active) {
        active.run();
        if (pending != null && !sameOperation(original, pending.binding().setup())) throw conflict();
        return Optional.ofNullable(pending);
    }

    /** Safe load-only status; configured but unavailable never becomes a new installation. */
    public Status status(StorageSetupScope original, Runnable active) {
        active.run();
        var state = states.guardedBy(active).load();
        if (!sameOperation(original, state.scope())) throw conflict();
        return new Status(mode, state.scope().clusterId(), state.scope().operationId(), state.scope().generation(),
                state.phase(), state.bindingVersion());
    }

    private Prepared prepare(Candidate input) {
        localCandidate(input);
        var installed = configuration.get().map(probe::normalize);
        StorageBinding.Connection config;
        if (mode == StorageBinding.Mode.CLOUD) {
            if (input.configuration() != null) throw conflict();
            config = installed.orElseThrow(StorageSetupService::unavailable);
        } else {
            if (input.configuration() == null) throw conflict();
            config = probe.normalize(input.configuration());
            if (installed.isPresent() && !sameConfigurationEndpoint(config, installed.get())) throw conflict();
        }
        Candidate normalized = new Candidate(config, probe.normalize(input.cache()), probe.validate(input.master()));
        if (java.util.stream.Stream.of(normalized.configuration(), normalized.cache(), normalized.master())
                .map(StorageBinding.Connection::database).distinct().count() != Layer.values().length)
            throw new TapstateException(ControlError.STORAGE_DATABASES_OVERLAP, Map.of(), null);
        ConnectorIdentity connector = target.identity(normalized.master());
        SourceResource source = (SourceResource) new DslParser().parse(new CanonicalWriter().write(
                target.definition(normalized.master(), StorageBinding.defaultSourceId(mode))));
        if (!source.id().equals(StorageBinding.defaultSourceId(mode)) || source.mode() != null || source.tables() != null
                || source.srs() != null || source.execution() != null || !normalized.master().uri().equals(source.config().get("uri"))
                || !Objects.equals(normalized.master().caPem(), source.config().get(CA_BUNDLE_FIELD))
                || !source.connector().equals(normalized.master().kind() == StorageBinding.Connection.Kind.ATLAS ? "mongodb-atlas" : "mongodb")) throw conflict();
        String hash = CanonicalHash.ofText(JsonWriter.write(List.of(mode.name(), connectionTree(normalized.configuration()),
                connectionTree(normalized.cache()), connectionTree(normalized.master()), CanonicalHash.of(source),
                connector.artifactHash(), connector.specHash())));
        return new Prepared(normalized, source, connector, hash);
    }

    private void requireInstalledConfiguration(StorageBinding.Connection expected) {
        var installed = configuration.get().map(probe::normalize).orElseThrow(StorageSetupService::unavailable);
        if (!sameConfigurationEndpoint(expected, installed)) throw conflict();
        if (states.load().phase() == StorageSetupStateStore.Phase.LOCAL_SETUP) throw unavailable();
    }
    private static TapstateException unavailable() {
        return new TapstateException(ControlError.STORAGE_UNAVAILABLE, Map.of(), null);
    }
    private void requireTests(StorageSetupScope expected, Prepared prepared, Proofs proofs) {
        var stamps = proofs.stamps();
        if (stamps == null || !stamps.keySet().equals(java.util.Set.of(Layer.CACHE))) throw testsRequired();
        Tested tested = tests.get(Layer.CACHE);
        if (tested == null || !tested.scope().equals(expected) || !tested.hash().equals(cacheHash(prepared.candidate().cache()))
                || !tested.token().equals(stamps.get(Layer.CACHE)) || !tested.expiresAt().isAfter(clock.instant())) throw testsRequired();
        if (tested.slow() && !proofs.confirmSlowCache()) {
            throw new TapstateException(ControlError.STORAGE_CACHE_PROFILE_CONFIRM_REQUIRED, Map.of(), null);
        }
    }

    private Candidate localCandidate(Candidate input) {
        Objects.requireNonNull(input, "input");
        var installed = configuration.get();
        if (mode == StorageBinding.Mode.CLOUD && input.configuration() != null) throw conflict();
        if (mode == StorageBinding.Mode.OP && input.configuration() == null) throw conflict();
        var config = mode == StorageBinding.Mode.CLOUD ? installed.orElseThrow(StorageSetupService::unavailable)
                : input.configuration();
        var local = new Candidate(probe.validate(config), probe.validate(input.cache()), probe.validate(input.master()));
        if (java.util.stream.Stream.of(local.configuration(), local.cache(), local.master())
                .map(StorageBinding.Connection::database).distinct().count() != Layer.values().length)
            throw new TapstateException(ControlError.STORAGE_DATABASES_OVERLAP, Map.of(), null);
        requireCloudKindFollowsUri(local.cache(), local.master());
        return local;
    }

    /**
     * Cloud storage has no operator-chosen connection kind: an SRV seed addresses Atlas, a plain host
     * list addresses a standard MongoDB deployment. The request's declared kind must be that same
     * derivation, so an Atlas-only validation rule cannot be skipped by relabelling an SRV seed.
     */
    private void requireCloudKindFollowsUri(StorageBinding.Connection... connections) {
        if (mode != StorageBinding.Mode.CLOUD) return;
        for (StorageBinding.Connection connection : connections) {
            var expected = connection.uri().regionMatches(true, 0, "mongodb+srv://", 0, "mongodb+srv://".length())
                    ? StorageBinding.Connection.Kind.ATLAS : StorageBinding.Connection.Kind.MONGODB;
            if (connection.kind() != expected)
                throw new TapstateException(ControlError.MALFORMED_REQUEST,
                        Map.of("reason", "a Cloud storage kind must follow its connection URI scheme"), null);
        }
    }
    private static String cacheHash(StorageBinding.Connection cache) {
        return CanonicalHash.ofText(JsonWriter.write(connectionTree(cache)));
    }

    private void requireSetup(StorageSetupScope expected, Runnable active) {
        operationActive.run(); active.run(); states.guardedBy(active).requireCurrent(expected, StorageSetupStateStore.Purpose.SETUP);
    }
    private static Object connectionTree(StorageBinding.Connection connection) {
        return List.of(connection.kind().name(), connection.uri(), connection.database(), connection.caPem() == null ? "" : connection.caPem());
    }
    private static boolean sameOperation(StorageSetupScope a, StorageSetupScope b) {
        return a.clusterId().equals(b.clusterId()) && a.installationId().equals(b.installationId()) && a.operationId().equals(b.operationId());
    }
    private static boolean sameConfigurationEndpoint(StorageBinding.Connection a, StorageBinding.Connection b) {
        // The owner file retains the normalized driver URI and trust input. Its local policy tag is
        // not a second persisted connection setting; both inputs already passed their own policy.
        return a.uri().equals(b.uri()) && a.database().equals(b.database()) && Objects.equals(a.caPem(), b.caPem());
    }
    private static TapstateException conflict() { return new TapstateException(ControlError.STORAGE_SCOPE_CONFLICT, Map.of(), null); }
    private static TapstateException testsRequired() { return new TapstateException(ControlError.STORAGE_TEST_REQUIRED, Map.of(), null); }
}
