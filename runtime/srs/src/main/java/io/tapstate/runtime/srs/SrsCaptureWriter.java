package io.tapstate.runtime.srs;

import com.hazelcast.config.InMemoryFormat;
import com.hazelcast.core.HazelcastInstance;
import io.tapstate.core.common.FailureFact;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.capture.CaptureListener;
import io.tapstate.spi.capture.CapturePort;
import io.tapstate.spi.capture.CaptureStart;
import io.tapstate.spi.capture.CaptureStartedListener;
import io.tapstate.spi.capture.SourcePosition;
import io.tapstate.spi.capture.Subscription;
import io.tapstate.spi.store.*;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** One original native capture session: actual models precede its events and complete checkpoints. */
public final class SrsCaptureWriter implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(SrsCaptureWriter.class.getName());
    private final CacheBusinessScope scope;
    private final String chainId;
    private final String startupResumeToken;
    // The writer monitor guards the first preflight's transition to the committed epoch.
    private SrsChainState opened;
    private Supplier<SrsChainState> publishFirstEpoch;
    private final Set<String> streams;
    private final WorkloadClaimFence fence;
    private final SrsChainStore chains;
    private final SrsModelStore models;
    private final SrsLogStore log;
    private final boolean indexed;
    private final List<SrsCaptureCheckpoint> pendingIndexBatches = new ArrayList<>();
    private long pendingIndexBytes;
    private final HazelcastInstance member;
    private final Runnable guard;
    private final boolean positionEditsRestricted;
    private final AtomicBoolean closed = new AtomicBoolean();
    // Counted down by close(): an append it fences is the closer's to report, as a source asked to close reports nothing.
    private final CountDownLatch stopping = new CountDownLatch(1);
    // The last failure of the owner's guard: an owner fences its capture mostly to stop it.
    private volatile Throwable ownerFence;
    /** As long as the source's own stop waits for its stream to end. */
    private static final long STOP_NANOS = TimeUnit.SECONDS.toNanos(7);
    private static final CompletableFuture<Throwable> APPENDED = CompletableFuture.completedFuture(null);
    private final ExecutorService appender = Executors.newSingleThreadExecutor(
            task -> Thread.ofPlatform().daemon().name("tapstate-srs-capture-append").unstarted(task));
    private final Object handOffs = new Object();
    // The last batch handed to the append thread; it completes with that append's failure, or null.
    private volatile CompletableFuture<Throwable> inFlight = APPENDED;
    // Records a failed append in the capture health the way the source records a failed callback.
    private final CompletableFuture<Consumer<Throwable>> failureReport = new CompletableFuture<>();
    private final java.util.Set<Subscription> sourceHandles = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final AtomicBoolean started = new AtomicBoolean();
    private final SrsPublishedModels copies;
    private final Map<String, SrsTableCheckpoint> frontiers = new LinkedHashMap<>();
    private final Map<String, SrsWriteGate> gates = new LinkedHashMap<>();
    private final AtomicReference<FutureTask<Map<String, Map<Op, CdcEventCapability>>>> capabilityProbe = new AtomicReference<>();
    private Map<String, Map<Op, CdcEventCapability>> capabilities = Map.of();
    private boolean capabilitiesDeclared;
    private boolean capabilitiesReady;
    private boolean streamPrepared;
    private SourceModelComparison streamComparison;
    private volatile boolean superseded;
    private long revision;
    private long batchOrder;
    private final boolean batchCheckpoints;
    private boolean checkpointInEpoch;
    private SrsCaptureCheckpoint pendingCheckpoint;

    /** The caller has already allocated this epoch and published its immutable serving selection. */
    public SrsCaptureWriter(CacheBusinessScope scope, SrsChainState opened, WorkloadClaimFence originalCapture,
                            SrsStores stores, HazelcastInstance member, Runnable requireActive) {
        this(scope, opened, originalCapture, stores, member, requireActive, false);
    }
    public SrsCaptureWriter(CacheBusinessScope scope, SrsChainState opened, WorkloadClaimFence originalCapture,
                            SrsStores stores, HazelcastInstance member, Runnable requireActive, boolean priorCacheHistory) {
        this(scope, opened, originalCapture, stores, member, requireActive, priorCacheHistory, false);
    }

    SrsCaptureWriter(CacheBusinessScope scope, SrsChainState opened, WorkloadClaimFence originalCapture,
            SrsStores stores, HazelcastInstance member, Runnable requireActive, boolean priorCacheHistory,
            boolean batchCheckpoints) {
        this(scope, opened, originalCapture, stores, member, requireActive, priorCacheHistory,
                batchCheckpoints, opened.servingTables(), null);
    }

    SrsCaptureWriter(CacheBusinessScope scope, SrsChainState opened, WorkloadClaimFence originalCapture,
            SrsStores stores, HazelcastInstance member, Runnable requireActive, boolean priorCacheHistory,
            boolean batchCheckpoints, Set<String> streams, Supplier<SrsChainState> publishFirstEpoch) {
        this.batchCheckpoints = batchCheckpoints;
        this.scope = Objects.requireNonNull(scope, "scope");
        this.opened = Objects.requireNonNull(opened, "opened");
        this.chainId = opened.miningChainId();
        this.startupResumeToken = opened.resumeToken();
        this.streams = Set.copyOf(streams);
        this.publishFirstEpoch = publishFirstEpoch;
        this.fence = Objects.requireNonNull(originalCapture, "originalCapture");
        this.member = Objects.requireNonNull(member, "member");
        this.guard = Objects.requireNonNull(requireActive, "requireActive");
        this.positionEditsRestricted = priorCacheHistory || opened.pendingFreshFull() != null
                || opened.checkpoint() != null && opened.checkpoint().positionEditsRestricted();
        Objects.requireNonNull(stores, "stores");
        if (streams.isEmpty() || !streams.containsAll(opened.requestedTables())
                || (publishFirstEpoch == null ? opened.epoch() < 1
                        : opened.epoch() != 0 || opened.resumeToken() != null || !opened.servingTables().isEmpty())
                || fence.key().type() != WorkloadClaimType.CAPTURE
                || !scope.clusterId().equals(fence.key().clusterId())
                || !opened.captureId().equals(fence.key().resourceId())) throw unproven();
        this.chains = stores.chains().guardedBy(this::requireActive);
        this.models = stores.models().guardedBy(this::requireActive);
        this.copies = models instanceof SrsPublishedModels.Provider provider ? provider.openPublishedModels() : null;
        this.log = stores.log();
        this.indexed = stores.batchCheckpoints().available();
        this.revision = opened.checkpointRevision();
        this.checkpointInEpoch = opened.checkpoint() != null && opened.checkpoint().position().order().epoch() == opened.epoch();
        this.batchOrder = checkpointInEpoch ? Math.max(0, opened.checkpoint().position().order().seq()) : 0;
        requireActive();
    }

    /** Called with actual selected metadata from each source session, before that session may read rows. */
    public synchronized void prepare(Map<String, SourceTable> actualTables) {
        prepare(actualTables, SourceModelComparison.DECLARED_STRUCTURE);
    }

    public synchronized void prepare(Map<String, SourceTable> actualTables, SourceModelComparison comparison) {
        if (opened.epoch() == 0) {
            requireActive();
            if (!actualTables.keySet().equals(streams)) throw unproven();
            var committed = publishFirstEpoch.get();
            if (committed.epoch() != 1 || committed.resumeToken() != null
                    || !committed.miningChainId().equals(opened.miningChainId())
                    || !committed.captureId().equals(opened.captureId())
                    || !committed.servingTables().equals(streams)) throw unproven();
            opened = committed;
            publishFirstEpoch = null;
        }
        prepareTables(actualTables, true, Objects.requireNonNull(comparison, "comparison"));
    }

    synchronized SrsChainState opened() {
        if (opened.epoch() == 0) throw unproven();
        return opened;
    }

    /** Publishes only tables this snapshot session actually reads; it grants no CDC preparation receipt. */
    public synchronized void prepareSnapshotTables(Map<String, SourceTable> actualTables) {
        prepareTables(actualTables, false, SourceModelComparison.DECLARED_STRUCTURE);
    }

    private void prepareTables(Map<String, SourceTable> actualTables, boolean completeSelection, SourceModelComparison comparison) {
        requireActive();
        Map<String, SourceTable> actual = new LinkedHashMap<>();
        for (var entry : Map.copyOf(actualTables).entrySet()) {
            var table = entry.getValue();
            if (!entry.getKey().equals(table.name())) throw unavailable(entry.getKey());
            actual.put(entry.getKey(), new SourceTable(table.name(), table.fields(), table.primaryKey(), table.indexes()));
        }
        if (actual.isEmpty() || !opened.servingTables().containsAll(actual.keySet())
                || (completeSelection && !actual.keySet().equals(opened.servingTables()))) throw unproven();
        // Resolve every original model before comparing observations or publishing a successor
        // epoch.
        String mismatch = validatePreparedTables(actual, comparison);
        if (mismatch != null) {
            if (completeSelection && opened.pendingFreshFull() == null && frontiers.isEmpty() && opened.checkpoint() != null
                    && opened.checkpoint().tables().keySet().equals(actual.keySet()))
                throw new SrsBaselineModelMismatch(opened.miningChainId(), mismatch);
            throw unavailable(mismatch);
        }
        var observations = new LinkedHashMap<SrsModelKey, SrsModelStore.InitialObservation>();
        for (var entry : actual.entrySet()) {
            if (!frontiers.containsKey(entry.getKey())) {
                var key = new SrsModelKey(opened.miningChainId(), entry.getKey(), scope.cacheIncarnation(), opened.epoch(), 0);
                observations.put(key, new SrsModelStore.InitialObservation(
                        SrsRingbuffer.ringName(opened.miningChainId(), entry.getKey()), entry.getValue()));
            }
        }
        if (!observations.isEmpty()) {
            var saved = models.publishObservedInitials(observations, fence, comparison);
            requireActive();
            for (var entry : observations.entrySet()) {
                var model = saved.get(entry.getKey());
                if (model == null || !model.key().equals(entry.getKey())
                        || !model.ringName().equals(entry.getValue().ring())
                        || !comparison.acceptsObservation(model.table(), entry.getValue().table()))
                    throw unavailable(entry.getKey().table());
            }
            for (var entry : observations.entrySet()) recordPreparedModel(entry.getKey().table(), saved.get(entry.getKey()));
        }
        requireActive();
        if (completeSelection && started.get()) {
            streamComparison = comparison;
            streamPrepared = true;
            declareCapabilities();
        }
    }

    synchronized boolean differsFrom(Map<String, SourceTable> expected) {
        ready();
        return expected.entrySet().stream().anyMatch(entry -> {
            var held = preparedModel(entry.getKey());
            return held != null && !streamComparison.acceptsObservation(held.table(), entry.getValue());
        });
    }

    // Serialize the cut with append and checkpoint flush. On refusal the old writer remains usable.
    synchronized SrsFreshFullReceipt replace(SrsFreshFullPreparation replacement, long epoch, String position,
            Map<String, SourceTable> actual, java.time.Instant at) {
        ready();
        if (epoch != opened.epoch() + 1 || !actual.keySet().equals(frontiers.keySet()) || !differsFrom(actual))
            throw unproven();
        try {
            var receipt = replacement.publish(epoch, position, actual, at);
            retireWriter();
            return receipt;
        } catch (RuntimeException | Error failure) {
            // A snapshot read can still see the old epoch while a commit is in flight.
            // Only a definite preparation refusal and an unchanged epoch allow further releases.
            try {
                var current = chains.load(chainId);
                if (!replacement.publicationExcluded()
                        || current.filter(state -> state.epoch() == opened.epoch()).isEmpty()) retireWriter();
            } catch (RuntimeException unavailable) {
                retireWriter();
                if (failure != unavailable) failure.addSuppressed(unavailable);
            }
            throw failure;
        }
    }

    private void retireWriter() {
        superseded = true;
        close();
    }

    boolean superseded() { return superseded; }

    private String validatePreparedTables(
            Map<String, SourceTable> actual, SourceModelComparison comparison) {
        var keys = new java.util.HashSet<SrsModelKey>();
        for (String table : actual.keySet()) {
            var baseline = baselineModel(table);
            if (baseline != null) keys.add(baseline);
        }
        // Compare inside the original read snapshot without retaining another copy of every body.
        java.util.function.Function<SrsModel, Boolean> matches = model ->
                comparison.acceptsObservation(model.table(), actual.get(model.key().table()));
        var accepted = models instanceof SrsPublishedModels.Selection reader
                ? reader.baselineSelection(keys, matches)
                : models.requireAll(keys).entrySet().stream().collect(java.util.stream.Collectors.toMap(
                        Map.Entry::getKey, entry -> matches.apply(entry.getValue())));
        String mismatch = null;
        for (String table : actual.keySet()) {
            var baseline = baselineModel(table);
            if (baseline != null && !Boolean.TRUE.equals(accepted.get(baseline))) mismatch = table;
            SrsModel held = preparedModel(table);
            if (held != null && !comparison.acceptsObservation(held.table(), actual.get(table)))
                throw unavailable(table);
            requireRecoverableRing(table);
        }
        return mismatch;
    }

    private SrsModel preparedModel(String table) {
        var held = frontiers.get(table);
        if (held == null) return null;
        requireActive();
        var key = held.model();
        var saved = copies == null ? null : copies.find(key).orElse(null);
        boolean missing = saved == null;
        if (missing) {
            saved = models.require(key);
            requireActive();
        }
        if (!key.equals(saved.key()) || !SrsRingbuffer.ringName(chainId, table).equals(saved.ringName()))
            throw unavailable(table);
        if (missing && copies != null) copies.remember(saved);
        requireActive();
        return saved;
    }

    private SrsModelKey baselineModel(String table) {
        if (opened.pendingFreshFull() != null) return opened.pendingFreshFull().models().get(table);
        SrsTableCheckpoint prior =
                opened.checkpoint() == null ? null : opened.checkpoint().tables().get(table);
        return prior == null ? null : prior.model();
    }

    private void requireRecoverableRing(String table) {
        String ring = SrsRingbuffer.ringName(opened.miningChainId(), table);
        var configuration = member.getConfig().findRingbufferConfig(ring);
        if (!configuration.getRingbufferStoreConfig().isEnabled()
                || !(configuration.getRingbufferStoreConfig().getFactoryImplementation()
                        instanceof SrsLogRingbufferStoreFactory factory)
                || !factory.backs(log)
                || configuration.getInMemoryFormat() != InMemoryFormat.OBJECT) {
            throw new TapstateException(
                    CaptureError.SRS_NOT_RECOVERABLE,
                    Map.of("chain", opened.miningChainId()),
                    null);
        }
    }

    private void recordPreparedModel(String table, SrsModel saved) {
        var key = saved.key();
        if (copies != null) copies.remember(saved);
        SrsTableCheckpoint prior =
                opened.checkpoint() == null ? null : opened.checkpoint().tables().get(table);
        long sequence =
                prior != null && prior.model().equals(key)
                        ? prior.sequence()
                        : saved.ddlSequence() - 1;
        frontiers.put(table, new SrsTableCheckpoint(key, sequence));
        log.openDailyCoverage(saved.ringName(), fence);
    }

    /** Starts only once; a snapshot preparation receipt cannot replace this CDC session's own callback. */
    public Subscription start(CapturePort port, CaptureConfig config, CaptureStart start, CaptureHealth health) {
        return start(port, config, start, health, CaptureObservation.none());
    }

    /** Optional observation wraps the physical source callback, never the durable writer or its ACK. */
    public Subscription start(CapturePort port, CaptureConfig config, CaptureStart start, CaptureHealth health,
            CaptureObservation observation) {
        Objects.requireNonNull(observation, "observation");
        Objects.requireNonNull(port, "port"); Objects.requireNonNull(config, "config");
        Objects.requireNonNull(start, "start"); Objects.requireNonNull(health, "health");
        requireActive();
        if (!Set.copyOf(config.streams()).equals(streams)) throw unproven();
        if (startupResumeToken != null && (!(start instanceof CaptureStart.Resume resume)
                || !startupResumeToken.equals(resume.position().token()))) throw unproven();
        if (!started.compareAndSet(false, true)) throw unproven();
        try {
            var recorded = (CaptureStartedListener) health.recording(new CaptureStartedListener() {
                @Override public void onStart(SourcePosition position) {
                    try { began(position); } catch (RuntimeException | Error failure) { close(); throw failure; }
                }
                @Override public void onBatch(List<Envelope> events, Optional<SourcePosition> position) { append(events, position); }
            });
            Subscription source = observation.start(recorded, observed -> {
                var handing = handingOff((CaptureStartedListener) observed);
                var cdc = port.cdc(config, start, handing, this::beforeRead);
                failureReport.complete(failure -> report(handing, recorded, cdc, failure));
                return cdc;
            });
            sourceHandles.add(source);
            try { requireActive(); }
            catch (RuntimeException | Error failure) {
                try { stopSource(source); } catch (RuntimeException | Error cleanup) { if (cleanup != failure) failure.addSuppressed(cleanup); }
                throw failure;
            }
            return new Subscription() {
                @Override public void acknowledge(SourcePosition durable) { requireActive(); source.acknowledge(durable); }
                @Override public void close() {
                    long deadline = System.nanoTime() + STOP_NANOS;
                    SrsCaptureWriter.this.close(); stopSource(source); awaitStopped(deadline);
                }
            };
        } catch (RuntimeException | Error failure) { close(); throw failure; }
    }

    private void beforeRead(Supplier<Map<String, Map<Op, CdcEventCapability>>> probe) {
        var result = probeCapabilities(probe);
        synchronized (this) {
            requireActive();
            capabilities = result;
            capabilitiesReady = true;
            declareCapabilities();
        }
    }

    private void declareCapabilities() {
        if (!streamPrepared || !capabilitiesReady || capabilitiesDeclared) return;
        for (String table : streams) {
            requireActive();
            log.declareCdcCapabilities(SrsRingbuffer.ringName(chainId, table), opened.epoch(), fence,
                    capabilities.getOrDefault(table, Map.of()));
        }
        capabilitiesDeclared = true;
    }

    private Map<String, Map<Op, CdcEventCapability>> probeCapabilities(
            Supplier<Map<String, Map<Op, CdcEventCapability>>> input) {
        var probe = new FutureTask<>(input::get);
        capabilityProbe.set(probe);
        if (closed.get()) probe.cancel(true);
        Thread.ofVirtual().name("srs-cdc-capability-probe").start(probe);
        try {
            var result = probe.get(1800, TimeUnit.MILLISECONDS);
            var selected = new LinkedHashMap<String, Map<Op, CdcEventCapability>>();
            for (String table : streams) {
                var evidence = result.get(table);
                if (evidence != null) selected.put(table, Map.copyOf(evidence));
            }
            return Map.copyOf(selected);
        } catch (TimeoutException unavailable) {
            return Map.of();
        } catch (InterruptedException cancelled) {
            Thread.currentThread().interrupt();
            throw new CancellationException("CDC capability probing was interrupted");
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof TapstateException) return Map.of();
            if (failed.getCause() instanceof RuntimeException runtime) throw runtime;
            if (failed.getCause() instanceof Error error) throw error;
            throw new IllegalStateException("unexpected CDC capability probe failure", failed.getCause());
        } finally {
            capabilityProbe.compareAndSet(probe, null);
            probe.cancel(true);
        }
    }

    /** Cleanup never needs business activation; a failed start retains the original source until it closes. */
    public void stopSources() {
        long deadline = System.nanoTime() + STOP_NANOS;
        Throwable first = null;
        for (var source : List.copyOf(sourceHandles)) {
            try { stopSource(source); }
            catch (RuntimeException | Error failure) {
                if (first == null) first = failure; else if (first != failure) first.addSuppressed(failure);
            }
        }
        if (first instanceof RuntimeException runtime) throw runtime;
        if (first instanceof Error error) throw error;
        awaitStopped(deadline);
    }
    private void stopSource(Subscription source) {
        if (!sourceHandles.contains(source)) return;
        source.close(); sourceHandles.remove(source);
    }

    private synchronized void began(SourcePosition position) {
        ready();
        if (opened.pendingFreshFull() != null) return;
        if (opened.checkpoint() == null || opened.checkpoint().position().order().epoch() != opened.epoch()) {
            remember(checkpointAt(new ChainPosition(SourceOrder.snapshotRow(opened.epoch()), position.token())));
            flushCheckpoint();
        }
    }

    /**
     * Hands each source batch to the append thread once the previous one is written, so the source reads the next
     * batch while this one is written down: one batch in flight, in order. The batch passes the observation and the
     * capture health on the append thread, so a position counts as received only once it is durable.
     */
    private CaptureStartedListener handingOff(CaptureStartedListener observed) {
        return new CaptureStartedListener() {
            // A stream fails at most once: the source's report of an append failure already reported here is dropped.
            private final AtomicBoolean failed = new AtomicBoolean();
            @Override public void onStart(SourcePosition position) { observed.onStart(position); }
            @Override public void onBatch(List<Envelope> events, Optional<SourcePosition> position) {
                try { handOff(observed, events, position); } catch (RuntimeException | Error failure) { close(); throw failure; }
            }
            @Override public void onError(Throwable error) { if (failed.compareAndSet(false, true)) observed.onError(error); }
            @Override public void onError(Throwable error, Map<String, Object> diagnostic) {
                if (failed.compareAndSet(false, true)) observed.onError(error, diagnostic);
            }
            @Override public void onFailure(FailureFact failure) { if (failed.compareAndSet(false, true)) observed.onFailure(failure); }
            @Override public void onAcknowledged(SourcePosition position) { observed.onAcknowledged(position); }
            @Override public void onAcknowledgeFailed(Throwable failure) { observed.onAcknowledgeFailed(failure); }
        };
    }

    private void handOff(CaptureListener observed, List<Envelope> events, Optional<SourcePosition> position) {
        synchronized (handOffs) {
            awaitHandedOff();
            requireActive();
            var batch = List.copyOf(events);
            var appended = new CompletableFuture<Throwable>();
            // Published before it can run, so a stop always waits for the append that may write.
            inFlight = appended;
            try { appender.execute(() -> appendNow(observed, batch, position, appended)); }
            catch (RuntimeException | Error unstarted) {
                appended.complete(null);
                if (unstarted instanceof RejectedExecutionException) throw fenced();
                throw unstarted;
            }
        }
    }

    /**
     * Waits for the batch in flight and raises its failure once, so the source stops the way it would have; the append
     * thread has already recorded it, unless a stop caused it.
     */
    void awaitHandedOff() {
        Throwable failed;
        try {
            failed = inFlight.get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new CancellationException("the SRS capture hand-off was interrupted");
        } catch (ExecutionException impossible) {
            throw new IllegalStateException(impossible);
        }
        if (failed == null) return;
        inFlight = APPENDED;
        if (failed instanceof Error error) throw error;
        if (failed instanceof RuntimeException runtime) throw runtime;
        throw new IllegalStateException(failed);
    }

    private void appendNow(CaptureListener observed, List<Envelope> batch, Optional<SourcePosition> position,
            CompletableFuture<Throwable> appended) {
        Throwable failed = null;
        boolean fencedByOwner = false;
        try {
            // Recorded under the writer monitor and before the writer closes, so nothing it fences is recorded first.
            synchronized (this) {
                try { observed.onBatch(batch, position); }
                catch (Throwable failure) {
                    failed = failure;
                    fencedByOwner = failure == ownerFence;
                    if (!fencedByOwner) reportUnlessStopped(failure);
                }
            }
            // The stop an owner fence announces decides, as a closing source's own does, within the stop's bound.
            if (fencedByOwner && !stopRequested(STOP_NANOS)) reportUnlessStopped(failed);
        } finally {
            if (failed != null) end();
            appended.complete(failed);
        }
    }

    private void reportUnlessStopped(Throwable failure) {
        if (stopRequested(0) && !(failure instanceof VirtualMachineError)) return;
        failureReport.thenAccept(report -> report.accept(failure));
    }

    private boolean stopRequested(long waitNanos) {
        try {
            return stopping.await(waitNanos, TimeUnit.NANOSECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return stopping.getCount() == 0;
        }
    }

    /**
     * Reports a failed append through the listener the source reports to, the way the source reports a failed
     * callback, and logs it as the source would; failing that, it is recorded in the capture health as it is.
     */
    private static void report(CaptureListener handing, CaptureListener recorded, Subscription source, Throwable failure) {
        try {
            var fact = source.failureFact(failure);
            log(fact.cause());
            handing.onFailure(fact);
        } catch (RuntimeException | Error unreported) {
            if (unreported != failure) failure.addSuppressed(unreported);
            log(failure);
            recorded.onFailure(new FailureFact(failure));
        }
    }

    private static void log(Throwable cause) {
        LOG.log(System.Logger.Level.WARNING, () -> "SRS capture append stopped on a failure ["
                + (cause instanceof TapstateException coded ? coded.code().code() : cause.getClass().getName()) + "]", cause);
    }

    /** A stop returns once no append can write any more, or reports the capture still ending at its deadline. */
    private void awaitStopped(long deadline) {
        try {
            inFlight.get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException | InterruptedException waiting) {
            if (waiting instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new TapstateException(CaptureError.STILL_ENDING, Map.of("captureId", fence.key().resourceId()), waiting);
        } catch (ExecutionException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    private synchronized void append(List<Envelope> events, Optional<SourcePosition> position) {
        ready();
        Map<String, List<SrsItem>> selected = new LinkedHashMap<>();
        for (int i = 0; i < events.size(); i++) {
            Envelope event = events.get(i);
            SrsTableCheckpoint model = frontiers.get(event.src());
            if (model == null) throw new TapstateException(CaptureError.EVENT_TABLE_NOT_SELECTED, Map.of("table", event.src()), null);
            // The connector's DDL origin is not a complete structural model or an ordered model boundary.
            if (event.op() == Op.DDL || event.op() == Op.READ) throw unavailable(event.src());
            if (event.ts() <= 0) throw new TapstateException(CaptureError.SRS_EVENT_TIME_UNAVAILABLE,
                    Map.of("chain", opened.miningChainId(), "table", event.src()), null);
            SourcePosition token = i == events.size() - 1 ? position.orElse(null) : null;
            selected.computeIfAbsent(event.src(), ignored -> new ArrayList<>()).add(new SrsItem(token, event.op(), event.ts(),
                    event.before(), event.after(), model.model().modelVersion(), fence, opened.epoch(), event.rowDelta()));
        }
        // Validate every table and model before admitting the first share of this source batch.
        for (var entry : selected.entrySet()) {
            requireActive();
            SrsWriteGate gate = gates.computeIfAbsent(entry.getKey(), table -> new SrsWriteGate(
                    new SrsRingbuffer(member.getRingbuffer(SrsRingbuffer.ringName(opened.miningChainId(), table)))));
            long last = CdcPhase.admitDurable(gate, entry.getKey(), entry.getValue(), this::requireActive);
            frontiers.put(entry.getKey(), new SrsTableCheckpoint(frontiers.get(entry.getKey()).model(), last));
        }
        position.ifPresent(token -> {
            if (batchOrder >= Long.MAX_VALUE - 1) throw unproven();
            long next = batchOrder + 1;
            remember(checkpointAt(new ChainPosition(new SourceOrder(opened.epoch(), next), token.token())));
            if (!batchCheckpoints || !checkpointInEpoch
                    || pendingIndexBatches.size() == SrsBatchCheckpointStore.MAX_BATCHES) flushCheckpoint();
            batchOrder = next;
        });
    }

    private SrsCaptureCheckpoint checkpointAt(ChainPosition position) {
        return new SrsCaptureCheckpoint(position, Map.copyOf(frontiers), positionEditsRestricted);
    }

    private void remember(SrsCaptureCheckpoint checkpoint) {
        if (indexed) {
            long bytes = SrsBatchCheckpointStore.evidenceBytes(chainId, opened.captureId(), checkpoint);
            if (bytes > SrsBatchCheckpointStore.MAX_EVIDENCE_BYTES) throw unproven();
            if (pendingIndexBytes + bytes > SrsBatchCheckpointStore.MAX_EVIDENCE_BYTES) flushCheckpoint();
            pendingIndexBatches.add(checkpoint);
            pendingIndexBytes += bytes;
        }
        pendingCheckpoint = checkpoint;
    }

    synchronized void flushCheckpoint() {
        var expected = pendingCheckpoint;
        if (expected == null) return;
        requireActive();
        var receipt = indexed
                ? chains.checkpointWithIndex(chainId, revision, List.copyOf(pendingIndexBatches), fence)
                : chains.checkpoint(chainId, revision, expected, fence);
        SrsChainState saved = receipt.orElseThrow(this::unproven);
        if (!expected.equals(saved.checkpoint()) || saved.checkpointRevision() != revision + 1) throw unproven();
        requireActive();
        revision = saved.checkpointRevision();
        checkpointInEpoch = true;
        pendingCheckpoint = null;
        pendingIndexBatches.clear();
        pendingIndexBytes = 0;
    }

    void pruneDailyCounts() {
        guard.run();
        for (String table : opened.servingTables()) {
            log.pruneDailyCounts(SrsRingbuffer.ringName(opened.miningChainId(), table), fence);
        }
    }

    void finishCheckpointing() {
        synchronized (handOffs) {
            // The batch in flight ends first, so finishing raises its failure, never the fence it would leave behind.
            awaitHandedOff();
            synchronized (this) {
                flushCheckpoint();
                end();
            }
        }
    }

    private void ready() {
        requireActive();
        if (!streamPrepared || !frontiers.keySet().equals(opened.servingTables())) throw unproven();
    }
    private void requireActive() {
        if (closed.get()) throw fenced();
        try { guard.run(); } catch (RuntimeException | Error fenced) { ownerFence = fenced; throw fenced; }
    }
    private static TapstateException fenced() {
        return new TapstateException(IoError.CACHE_BUSINESS_FENCED, Map.of(), null);
    }
    private TapstateException unproven() {
        return new TapstateException(IoError.SRS_CHECKPOINT_UNPROVEN, Map.of("chain", chainId), null);
    }
    private TapstateException unavailable(String table) {
        return new TapstateException(IoError.SRS_MODEL_UNAVAILABLE,
                Map.of("chain", opened.miningChainId(), "table", table, "version", "0"), null);
    }
    @Override public void close() {
        stopping.countDown();
        end();
    }
    /** Closes the writer without stopping its capture: what it then fences is still the capture's failure. */
    private void end() {
        closed.set(true);
        appender.shutdown();
        var probe = capabilityProbe.getAndSet(null);
        if (probe != null) probe.cancel(true);
        if (copies != null) copies.close();
    }
}
