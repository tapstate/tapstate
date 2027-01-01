package io.tapstate.adapters.pdk;

import static io.tapstate.adapters.pdk.ConnectorError.Parameters.CONNECTOR;
import static io.tapstate.adapters.pdk.ConnectorError.Parameters.DETAIL;

import io.tapstate.core.common.FailureFact;
import io.tapstate.core.common.RetryPolicy;
import io.tapstate.core.common.RetryWindow;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.RowValueError;
import io.tapstate.spi.store.RetrySettingsStore;
import io.tapdata.pdk.apis.functions.PDKMethod;
import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.spi.capture.CaptureBatch;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.capture.CaptureListener;
import io.tapstate.spi.capture.CaptureStartedListener;
import io.tapstate.spi.capture.CapturePort;
import io.tapstate.spi.capture.CaptureStart;
import io.tapstate.spi.capture.ConnectionReport;
import io.tapstate.spi.capture.DiscoveredSchema;
import io.tapstate.spi.capture.FieldSchema;
import io.tapstate.spi.capture.SourcePosition;
import io.tapstate.spi.capture.SourceOperationObserver;
import io.tapstate.spi.capture.SharedNotes;
import io.tapstate.spi.capture.SnapshotSession;
import io.tapstate.spi.capture.SnapshotPreparation;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.spi.capture.SnapshotOnlyCapture;
import io.tapstate.spi.capture.Subscription;
import io.tapstate.spi.store.KeyedStateStore;
import io.tapstate.spi.capture.TableSchema;
import io.tapdata.entity.event.TapBaseEvent;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.control.ControlEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.cache.Entry;
import io.tapdata.entity.utils.cache.Iterator;
import io.tapdata.entity.utils.cache.KVReadOnlyMap;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.functions.connector.common.ReleaseExternalFunction;
import io.tapdata.pdk.apis.functions.connector.source.BatchReadFunction;
import io.tapdata.pdk.apis.functions.connector.source.StreamReadFunction;
import io.tapdata.pdk.apis.functions.connector.source.TimestampToStreamOffsetFunction;
import io.tapdata.pdk.apis.functions.connector.target.FlushOffsetFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;

/**
 * The PDK implementation of the read-side capture port: it provisions a connector, refuses it with a
 * code if its declared API level is incompatible, drives its registered read functions through the
 * frozen PDK contract, and projects the PDK events to the tapstate envelope. Connector-side read
 * failures and unprojectable events surface as coded connector-domain exceptions; asking a connector
 * for a read capability it does not provide is a caller invariant violation (the DSL validated the
 * connector's modes upstream) and crashes bare rather than being laundered into a code.
 *
 * <p>A snapshot read runs on a background thread of its own, staying a few of the connector's batches ahead
 * of whoever takes the rows, who decodes each batch as it takes it; the connector's read loop waits when it
 * gets further ahead than that, so a table of any size holds the same few thousand rows at once. The cdc
 * stream runs on a background thread that delivers each decoded change to the listener; how a
 * stream failure reaches the caller and the backpressure that bounds the stream belong to the runtime that
 * owns stream execution, not to this port.
 */
public final class PdkCapturePort implements CapturePort, SnapshotSession.PreparedProvider, SnapshotOnlyCapture, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(PdkCapturePort.class);

    /** This source artifact is verified to supply a position on a quiet resumed stream. */
    public static boolean supportsPositionedResume(String connector, String artifactHash) {
        return MongoUpdateEvidence.originalArtifact(connector, artifactHash);
    }

    private static final int BATCH_SIZE = 1000;
    private static final int SAMPLE_SIZE = 10;
    private static final long SHUTDOWN_JOIN_MILLIS = 2000;
    private static final long CDC_SHUTDOWN_GRACE_MILLIS = 5000;

    /** The longest an Oracle LogMiner start waits for connector initialization and schema discovery. */
    public static final Duration DEFAULT_PREFLIGHT_TIMEOUT = Duration.ofSeconds(30);

    /**
     * How often a cdc subscription hands its connector the latest position it was told the source may
     * release. Often enough that what a source keeps past that position stays a few seconds' worth, and
     * seldom enough that re-handing an unchanged position -- which is what most intervals do -- costs the
     * source one small write every few seconds.
     */
    private static final Duration DEFAULT_ACKNOWLEDGE_INTERVAL = Duration.ofSeconds(5);

    /**
     * The least time between two warnings about one subscription's acknowledgements failing. A source that
     * refuses one usually refuses each one after it, once an interval, and a line per refusal would bury
     * the log under a single fact; the listener still hears every one of them.
     */
    private static final long ACKNOWLEDGE_WARNING_INTERVAL_NANOS = Duration.ofMinutes(1).toNanos();

    /**
     * The longest a release waits for its connector to let go of what it set up on the source. Clearing a
     * pipeline waits on it, on the thread that also keeps renewing this member's claims on the pipelines it
     * drives -- every 10 s on a 30 s lease by default -- so a release has to leave that room. Ten seconds is
     * long enough for a source that answers, where letting go of a slot takes well under one, and for a
     * PostgreSQL driver's own 10 s connect timeout to answer for a source that cannot be reached.
     */
    private static final Duration DEFAULT_RELEASE_TIMEOUT = Duration.ofSeconds(10);

    /**
     * The notes a connector keeps to name something it set up on its source that its release function lets go
     * of: the postgres connector, and the connectors built on it, keep their replication slot's name under
     * this key. Read for any connector, only to say what a release asks to let go of, and what is left there
     * when it fails.
     */
    static final List<String> NOTES_NAMING_SOURCE_RESOURCES = List.of("tapdata_pg_slot");

    private final ConnectorProvisioner provisioner;
    private final KeyedStateStore stateStore;
    private final ConnectorNoteScopes noteScopes;
    private final Duration preflightTimeout;
    private final long acknowledgeIntervalNanos;
    private final LongSupplier nanoClock;
    private final Duration releaseTimeout;
    private final SnapshotPreparer snapshotPreparer;
    private final StreamPreparer streamPreparer;
    private static final class PendingPreflight {
        private final StreamOwner owner;
        private final PdkConnector connector;
        private final Thread worker;
        private final CdcDelivery delivery;
        private CompletableFuture<Void> attempt;
        private boolean cancelled, stopped, closed;
        // Published by completion of the attempt. Host cleanup alone may still be retried after stop.
        private boolean stopRefused;

        PendingPreflight(StreamOwner owner, PdkConnector connector, Thread worker, CdcDelivery delivery) {
            this.owner = owner;
            this.connector = connector;
            this.worker = worker;
            this.delivery = delivery;
        }
        String connectorId(){return connector.connectorId();}

        synchronized CompletableFuture<Void> closeAttempt() {
            if (attempt != null && (!attempt.isCompletedExceptionally() || stopRefused)) return attempt;
            var next=new CompletableFuture<Void>();attempt=next;
            var cleanup=new Thread(() -> finish(next),"tapstate-cdc-cleanup-"+connector.connectorId());
            cleanup.setDaemon(true);cleanup.start();return next;
        }

        private void stopPlugin() throws Throwable {
            var approved = new AtomicReference<Throwable>();
            try {
                connector.stopForCleanup(approved::set);
                stopped = true;
            } catch (Throwable failure) {
                stopRefused = failure != approved.get();
                throw failure;
            }
        }

        private void finish(CompletableFuture<Void> result) {
            boolean interrupted=false;Throwable failure=null;
            worker.interrupt();
            try {
                if(!cancelled)try {connector.cancelDrive();cancelled=true;}catch(Throwable cancel){failure=cancel;}
                if(!stopped)try {stopPlugin();}catch(Throwable stop){
                    if(failure==null)failure=stop;else if(failure!=stop)failure.addSuppressed(stop);
                }
                // Never retire a worker or its connector on an unconfirmed stop.
                if(stopped) {
                    while(worker.isAlive())try {worker.join();}catch(InterruptedException ignored){interrupted=true;}
                    delivery.awaitDrained();
                    if(!closed)try {connector.close();closed=true;}catch(Throwable close){
                        if(failure==null)failure=close;else if(failure!=close)failure.addSuppressed(close);
                    }
                }
            } finally {
                if(failure==null)result.complete(null);else result.completeExceptionally(failure);
                if(interrupted)Thread.currentThread().interrupt();
            }
        }
    }
    private final Set<PendingPreflight> pendingPreflights;
    private Set<CdcClose> closingStreams = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private java.util.function.Predicate<Throwable> deferredPreflightClose = failure -> false;

    /** The original host can take responsibility for closing a specifically identified failed opening. */
    public PdkCapturePort withDeferredPreflightClose(java.util.function.Predicate<Throwable> deferred) {
        deferredPreflightClose = Objects.requireNonNull(deferred, "deferred");
        return this;
    }

    private java.util.function.Consumer<io.tapstate.core.common.FailureFact> openingFailure = ignored -> {};

    /** The start owner receives one original failure before an opening handle can be returned. */
    public PdkCapturePort withOpeningFailure(java.util.function.Consumer<io.tapstate.core.common.FailureFact> receiver) {
        openingFailure = Objects.requireNonNull(receiver, "receiver");
        return this;
    }

    private void openingFailed(PdkConnector connector, Throwable failure) {
        if (failure instanceof VirtualMachineError || failure instanceof CancellationException) return;
        try {
            openingFailure.accept(connector == null ? io.tapstate.core.common.FailureFact.unavailable(failure)
                    : connector.failureFact(failure));
        } catch (RuntimeException | LinkageError unavailable) {
            // Optional diagnostics never replace the original opening failure.
        }
    }

    private PdkConnector openRuntime(CaptureConfig config) {
        try { return open(config); }
        catch (RuntimeException | Error failure) { openingFailed(null, failure); throw failure; }
    }

    private Function<String, RetryPolicy> readRetries = operation -> RetrySettingsStore.DEFAULT.disabled();
    private boolean boundedDeliveries;
    private HostShutdown hostShutdown;
    private boolean firstSharedEpoch;
    private java.util.function.Predicate<String> replayableSnapshot = table -> false;
    private Set<String> replicaCoveredSnapshotTables = Set.of();
    private Runnable beforeSnapshotRows = () -> {};
    private Consumer<FailureFact> streamInterrupted;
    private Runnable streamRecovered = () -> {};
    private java.util.function.BooleanSupplier streamReopening = () -> false;
    private static final Duration STREAM_RECOVERY_CONFIRMATION_DELAY = Duration.ofMinutes(30);
    private StreamRecoveryScheduler streamRecoveryScheduler = PdkCapturePort::scheduleStreamRecovery;

    public PdkCapturePort withReadRetries(Function<String, RetryPolicy> policies) {
        readRetries = Objects.requireNonNull(policies);
        return this;
    }

    /** Applies the batch size requested from the PDK to one cluster capture's admitted staging. */
    public PdkCapturePort withBoundedDeliveries(boolean enabled) {
        boundedDeliveries = enabled;
        return this;
    }

    /** The provisioner here is pinned to the capture origin, including on retained-log replay. */
    public boolean declaresFixedColumns(CaptureConfig config) {
        return fixedColumns(provisioner.resolve(config.connectorId()).spec());
    }

    static boolean fixedColumns(String spec) {
        if (spec == null || !(io.tapstate.core.common.JsonReader.parse(spec) instanceof Map<?, ?> root)
                || !(root.get("properties") instanceof Map<?, ?> properties)
                || !(properties.get("tags") instanceof List<?> tags)
                || !tags.contains("Database") || tags.contains("schema-free")
                || !(root.get("configOptions") instanceof Map<?, ?> options)
                || !(options.get("capabilities") instanceof List<?> capabilities)) return false;
        return capabilities.stream().noneMatch(value -> value instanceof Map<?, ?> capability
                && "dynamic_schema".equals(capability.get("id")));
    }

    public static int deliveryBatchSize() { return BATCH_SIZE; }

    public static int cdcInFlightBatches() { return 1; }

    public static int snapshotInFlightBatches() {
        // The queue, the producer waiting to enqueue and the consumer decoding a batch.
        return PdkCaptureBatch.READ_AHEAD + 2;
    }

    /** Row slots for a snapshot and a CDC tail coexisting on one source. */
    public static long boundedStagingRecordsPerSource() {
        // Snapshot takes raw rows from the read-ahead queue while decoding the matching batch.
        // CDC owns decoded rows through synchronous delivery, including downstream copies for ordering and append.
        return (long) BATCH_SIZE * (snapshotInFlightBatches() + 2 + 4 * cdcInFlightBatches());
    }

    /** Only callers with proven replay-safe downstream effects may restart a partially read table. */
    public PdkCapturePort withReplayableSnapshotTables(java.util.function.Predicate<String> replayable) {
        replayableSnapshot = Objects.requireNonNull(replayable);
        return this;
    }

    /** Keeps connector metadata and the source seam for prepared tables whose rows the host supplies. */
    public PdkCapturePort withReplicaCoveredSnapshotTables(Set<String> tables) {
        return withReplicaCoveredSnapshotTables(tables, () -> {});
    }

    public PdkCapturePort withReplicaCoveredSnapshotTables(Set<String> tables, Runnable beforeRows) {
        beforeSnapshotRows = Objects.requireNonNull(beforeRows);
        replicaCoveredSnapshotTables = Set.copyOf(tables);
        return this;
    }

    /** The capture owner can replace the reader using its durable recovery boundary. */
    public PdkCapturePort withStreamRecovery(Consumer<FailureFact> interrupted, Runnable recovered,
            java.util.function.BooleanSupplier reopening) {
        streamInterrupted = Objects.requireNonNull(interrupted);
        streamRecovered = Objects.requireNonNull(recovered);
        streamReopening = Objects.requireNonNull(reopening);
        return this;
    }

    @FunctionalInterface
    interface StreamRecoveryScheduler {
        default long nanoTime() { return System.nanoTime(); }

        /** Schedule a future confirmation and return its cancellation action. */
        Runnable scheduleAt(long cutoffNanos, Runnable confirm);
    }

    PdkCapturePort withStreamRecoveryScheduler(StreamRecoveryScheduler scheduler) {
        streamRecoveryScheduler = Objects.requireNonNull(scheduler);
        return this;
    }

    private SourceOperationObserver operationObserver = SourceOperationObserver.NONE;

    /** Installed only by an original running-source assembly, never by a manual connection test. */
    public PdkCapturePort withOperationObserver(SourceOperationObserver observer) {
        this.operationObserver = Objects.requireNonNull(observer); return this;
    }
    private final java.util.concurrent.ConcurrentMap<PdkConnector,SourceOperationObserver> driveObservers=new java.util.concurrent.ConcurrentHashMap<>();
    private PdkConnector observed(PdkConnector connector,String phase) {
        driveObservers.put(connector,operationObserver.fork(phase));return connector;
    }
    private void closeObserver(PdkConnector connector) {
        var observer=driveObservers.remove(connector);if(observer!=null)observer.close();
    }
    private <T> T operation(PdkConnector connector,SourceOperationObserver.Capability capability,PdkConnector.Action<T> action) throws Throwable {
        return operation(connector,"connection",capability,action);
    }
    private <T> T operation(PdkConnector connector,String access,SourceOperationObserver.Capability capability,PdkConnector.Action<T> action) throws Throwable {
        T result;
        try {result=action.run();}catch(Throwable failure){reportOperation(connector,access,capability,failure);throw failure;}
        reportOperation(connector,access,capability,null);return result;
    }
    private void reportOperation(PdkConnector connector,String access,SourceOperationObserver.Capability capability,Throwable failure) {
        try {driveObservers.getOrDefault(connector,SourceOperationObserver.NONE).completed(access,capability,failure);}
        catch(RuntimeException unavailable){LOG.warn("Source operation collection is degraded");}
    }

    /** Accepts exact metadata from this open connector session before its first source row is read. */
    @FunctionalInterface
    public interface SnapshotPreparer {
        void prepare(SnapshotPreparation request, SourcePosition sampledSeam, Map<String, SourceTable> actualTables);
    }

    /** Accepts exact metadata from this CDC connector session before its stream may begin. */
    @FunctionalInterface
    public interface StreamPreparer {
        void prepare(Map<String, SourceTable> actualTables);
    }

    /** The returned port keeps both preparation owners and the same connector and note configuration. */
    public PdkCapturePort withSnapshotPreparation(SnapshotPreparer prepare) {
        var configured = new PdkCapturePort(provisioner, stateStore, preflightTimeout, Duration.ofNanos(acknowledgeIntervalNanos),
                nanoClock, releaseTimeout, noteScopes, Objects.requireNonNull(prepare, "prepare"), streamPreparer, pendingPreflights);
        return withPortSettings(configured);
    }


    /** The host callback runs outside the connector loader and completes before CDC preflight succeeds. */
    public PdkCapturePort withStreamPreparation(StreamPreparer prepare) {
        var configured = new PdkCapturePort(provisioner, stateStore, preflightTimeout, Duration.ofNanos(acknowledgeIntervalNanos),
                nanoClock, releaseTimeout, noteScopes, snapshotPreparer, Objects.requireNonNull(prepare, "prepare"), pendingPreflights);
        return withPortSettings(configured);
    }

    private PdkCapturePort withPortSettings(PdkCapturePort configured) {
        configured.hostShutdown = hostShutdown;
        configured.firstSharedEpoch = firstSharedEpoch;
        configured.closingStreams = closingStreams;
        configured.streamInterrupted = streamInterrupted;
        configured.streamRecovered = streamRecovered;
        configured.streamReopening = streamReopening;
        configured.streamRecoveryScheduler = streamRecoveryScheduler;
        return configured.withOperationObserver(operationObserver).withOpeningFailure(openingFailure)
                .withDeferredPreflightClose(deferredPreflightClose).withReadRetries(readRetries)
                .withReplayableSnapshotTables(replayableSnapshot)
                .withReplicaCoveredSnapshotTables(replicaCoveredSnapshotTables, beforeSnapshotRows)
                .withBoundedDeliveries(boundedDeliveries);
    }

    /** Configured capture notes use the configuration domain, independently of generic operator state. */
    public static PdkCapturePort withRequiredNotes(ConnectorProvisioner provisioner, KeyedStateStore stateStore,
            ConnectorNoteScopes noteScopes) {
        return new PdkCapturePort(provisioner, stateStore, DEFAULT_PREFLIGHT_TIMEOUT,
                DEFAULT_ACKNOWLEDGE_INTERVAL, System::nanoTime, DEFAULT_RELEASE_TIMEOUT,
                Objects.requireNonNull(noteScopes, "noteScopes"));
    }

    /** For the drives that keep nothing: no store, so nothing a connector writes is filed anywhere. */
    public PdkCapturePort(ConnectorProvisioner provisioner) {
        this(provisioner, null, DEFAULT_PREFLIGHT_TIMEOUT);
    }

    public PdkCapturePort(ConnectorProvisioner provisioner, KeyedStateStore stateStore) {
        this(provisioner, stateStore, DEFAULT_PREFLIGHT_TIMEOUT);
    }

    public PdkCapturePort(
            ConnectorProvisioner provisioner, KeyedStateStore stateStore, Duration preflightTimeout) {
        this(provisioner, stateStore, preflightTimeout, DEFAULT_ACKNOWLEDGE_INTERVAL, System::nanoTime);
    }

    /**
     * As above, with how often a cdc subscription hands its connector the latest acknowledged position, and
     * the clock that interval is measured on -- for a case that has to cross the interval without waiting
     * it out.
     */
    PdkCapturePort(ConnectorProvisioner provisioner, KeyedStateStore stateStore, Duration preflightTimeout,
            Duration acknowledgeInterval, LongSupplier nanoClock) {
        this(provisioner, stateStore, preflightTimeout, acknowledgeInterval, nanoClock, DEFAULT_RELEASE_TIMEOUT);
    }

    /** As above, with how long a release waits for its connector -- for a case that cannot wait a minute. */
    PdkCapturePort(ConnectorProvisioner provisioner, KeyedStateStore stateStore, Duration preflightTimeout,
            Duration acknowledgeInterval, LongSupplier nanoClock, Duration releaseTimeout) {
        this(provisioner, stateStore, preflightTimeout, acknowledgeInterval, nanoClock, releaseTimeout, null);
    }

    PdkCapturePort(ConnectorProvisioner provisioner, KeyedStateStore stateStore, Duration preflightTimeout,
            Duration acknowledgeInterval, LongSupplier nanoClock, Duration releaseTimeout, ConnectorNoteScopes noteScopes) {
        this(provisioner, stateStore, preflightTimeout, acknowledgeInterval, nanoClock, releaseTimeout, noteScopes, null);
    }

    private PdkCapturePort(ConnectorProvisioner provisioner, KeyedStateStore stateStore, Duration preflightTimeout,
            Duration acknowledgeInterval, LongSupplier nanoClock, Duration releaseTimeout, ConnectorNoteScopes noteScopes,
            SnapshotPreparer snapshotPreparer) {
        this(provisioner,stateStore,preflightTimeout,acknowledgeInterval,nanoClock,releaseTimeout,noteScopes,snapshotPreparer,null);
    }

    private PdkCapturePort(ConnectorProvisioner provisioner, KeyedStateStore stateStore, Duration preflightTimeout,
            Duration acknowledgeInterval, LongSupplier nanoClock, Duration releaseTimeout, ConnectorNoteScopes noteScopes,
            SnapshotPreparer snapshotPreparer, StreamPreparer streamPreparer) {
        this(provisioner,stateStore,preflightTimeout,acknowledgeInterval,nanoClock,releaseTimeout,noteScopes,snapshotPreparer,streamPreparer,
                java.util.concurrent.ConcurrentHashMap.newKeySet());
    }
    private PdkCapturePort(ConnectorProvisioner provisioner, KeyedStateStore stateStore, Duration preflightTimeout,
            Duration acknowledgeInterval, LongSupplier nanoClock, Duration releaseTimeout, ConnectorNoteScopes noteScopes,
            SnapshotPreparer snapshotPreparer, StreamPreparer streamPreparer, Set<PendingPreflight> pendingPreflights) {
        this.pendingPreflights = Objects.requireNonNull(pendingPreflights,"pendingPreflights");
        this.streamPreparer = streamPreparer;
        this.snapshotPreparer = snapshotPreparer;
        this.provisioner = provisioner;
        this.noteScopes = noteScopes;
        this.stateStore = stateStore;
        this.preflightTimeout = requirePositive(preflightTimeout, "preflightTimeout");
        this.acknowledgeIntervalNanos = requirePositive(acknowledgeInterval, "acknowledgeInterval").toNanos();
        this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
        this.releaseTimeout = requirePositive(releaseTimeout, "releaseTimeout");
    }

    private static Duration requirePositive(Duration value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    @Override
    public CaptureBatch snapshot(CaptureConfig config) {
        return snapshot(config, true);
    }

    @Override
    public CaptureBatch snapshotOnly(CaptureConfig config) {
        return snapshot(config, false);
    }

    private CaptureBatch snapshot(CaptureConfig config, boolean sampleSeam) {
        PdkConnector connector = observed(openRuntime(config),"snapshot");
        BatchReadFunction batch;
        try {
            // Resolve the read capability before entering the drive: a non-source connector is a caller
            // invariant violation (the modes were validated upstream) and crashes bare here rather than
            // being laundered into a coded capture failure.
            batch = requireFunction(connector.functions().getBatchReadFunction());
        } catch (RuntimeException e) {
            connector.stopQuietly();
            connector.close();closeObserver(connector);
            throw e;
        }
        // The batch stops and closes the connector itself when the read fails before its seam is taken, and
        // on close afterwards.
        try {
            var opened=PdkCaptureBatch.start(connector,
                    reading->read(connector,()->batchRead(connector,config,batch,reading,sampleSeam)),
                    "tapstate-snapshot-"+connector.connectorId());
            if(driveObservers.get(connector)==SourceOperationObserver.NONE){
                closeObserver(connector);return opened;
            }
            return new CaptureBatch() {
                public io.tapstate.core.common.FailureFact failureFact(Throwable failure){return opened.failureFact(failure);}
                public Optional<SourcePosition> seam(){return opened.seam();}
                public boolean hasNext(){return opened.hasNext();}
                public Envelope next(){return opened.next();}
                public void close(){try{opened.close();}finally{closeObserver(connector);}}
            };
        }catch(RuntimeException | Error failure){openingFailed(connector,failure);closeObserver(connector);throw failure;}
    }

    /** One initialized connector serves every table of a chained snapshot round. */
    @Override
    public SnapshotSession snapshotSession(CaptureConfig config) { return openSnapshotSession(config, null); }

    @Override
    public SnapshotSession snapshotSession(CaptureConfig config, SnapshotPreparation preparation) {
        Objects.requireNonNull(preparation, "preparation");
        if (snapshotPreparer == null) throw snapshotPreparationUnavailable(config, "no preparation owner is installed");
        return openSnapshotSession(config, preparation);
    }

    private SnapshotSession openSnapshotSession(CaptureConfig config, SnapshotPreparation preparation) {
        PdkConnector connector = observed(openRuntime(config),"snapshot");
        try {
            BatchReadFunction batch = requireFunction(connector.functions().getBatchReadFunction());
            return new SharedSnapshotSession(connector, config, batch, preparation);
        } catch (RuntimeException | Error failure) {
            openingFailed(connector, failure);
            connector.close();closeObserver(connector);
            throw failure;
        }
    }

    private final class SharedSnapshotSession implements SnapshotSession {

        private final PdkConnector connector;
        private final CaptureConfig config;
        private final BatchReadFunction batch;
        private final SnapshotPreparation preparation;
        private final Set<String> replicaCovered;
        private final AtomicReference<PreparedSnapshot> prepared = new AtomicReference<>();
        private PdkCaptureBatch active;
        private volatile boolean closed;
        private final CompletableFuture<Void> ending = new CompletableFuture<>();

        private SharedSnapshotSession(PdkConnector connector, CaptureConfig config, BatchReadFunction batch, SnapshotPreparation preparation) {
            this.connector = connector;
            this.config = config;
            this.batch = batch;
            this.preparation = preparation;
            this.replicaCovered = preparation == null ? Set.of() : replicaCoveredSnapshotTables;
        }

        @Override public synchronized io.tapstate.core.common.FailureFact failureFact(Throwable failure) {
            return active == null ? new io.tapstate.core.common.FailureFact(failure) : active.failureFact(failure);
        }

        @Override
        public CaptureBatch read(String table) {
            if (preparation != null && !config.streams().isEmpty() && !config.streams().contains(table)) {
                throw snapshotPreparationUnavailable(config, "the table is outside the prepared selection");
            }
            PdkCaptureBatch opened = PdkCaptureBatch.unstarted(connector,
                    reading -> {
                        PreparedSnapshot snapshot = prepared.get();
                        if (snapshot == null) {
                            snapshot = PdkCapturePort.read(connector, () -> prepareSnapshot(connector, config, true));
                            if (preparation != null) {
                                SourcePosition seam = snapshot.seam().orElseThrow(() -> snapshotPreparationUnavailable(config,
                                        "the connector reported no stream position"));
                                var selected = new ArrayList<TapTable>();
                                for (String name : config.streams().isEmpty() ? snapshot.discovered().keySet() : config.streams()) {
                                    TapTable actual = snapshot.discovered().get(name);
                                    if (actual == null) throw snapshotPreparationUnavailable(config, "a selected table was not discovered");
                                    selected.add(actual);
                                }
                                var actual = new LinkedHashMap<String, SourceTable>();
                                for (SourceTable model : PdkSchemaDiscoverer.enteredModel(config.connectorId(), selected).tables()) actual.put(model.name(), model);
                                if (!actual.containsKey(table)) throw snapshotPreparationUnavailable(config, "the table is outside the prepared selection");
                                snapshotPreparer.prepare(preparation, seam, Map.copyOf(actual));
                            }
                            prepared.set(snapshot);
                        }
                        if (closed || reading.isClosed()) throw new CancellationException("the snapshot session was closed during preparation");
                        reading.seamSampled(snapshot.seam());
                        // The seam lets a fresh shared tail start. Do not read the first row before its replicas are ready.
                        if (preparation != null) beforeSnapshotRows.run();
                        if (closed || reading.isClosed() || replicaCovered.contains(table)) return;
                        PreparedSnapshot ready = snapshot;
                        PdkCapturePort.read(connector, () -> { readTable(connector, ready, table, batch, reading); return null; });
                    },
                    "tapstate-snapshot-" + connector.connectorId(), false);
            synchronized (this) {
                if (closed) throw new CancellationException("the snapshot session was closed");
                if (active != null && (!active.isClosed() || active.isReading())) {
                    throw new IllegalStateException("close the previous snapshot table read before opening another");
                }
                active = opened;
                opened.startReader();
            }
            try {
                opened.awaitSeam();
                if (closed) throw new CancellationException("the snapshot session was closed during preparation");
                return opened;
            } catch (RuntimeException | Error failure) {
                openingFailed(connector, failure);
                if (!closed) try { close(); } catch (RuntimeException | Error cleanup) { failure.addSuppressed(cleanup); }
                throw failure;
            }
        }

        @Override
        public void close() {
            closeObserver(connector);
            synchronized (this) {
                if (!closed) {
                    closed = true; var reading = active;
                    if (reading != null) reading.requestClose();
                    var owner = new Thread(() -> {
                        try {
                            connector.stopQuietly();
                            if (reading != null) { reading.awaitReader(); reading.close(); }
                            connector.close(); ending.complete(null);
                        } catch (RuntimeException | Error failure) { ending.completeExceptionally(failure); }
                    }, "tapstate-snapshot-session-ending-" + connector.connectorId());
                    owner.setDaemon(true); owner.start();
                }
            }
            try { ending.get(SHUTDOWN_JOIN_MILLIS,TimeUnit.MILLISECONDS); }
            catch (InterruptedException stopping) {
                Thread.currentThread().interrupt();
                throw new TapstateException(ConnectorError.CAPTURE_FAILED,Map.of(CONNECTOR,connector.connectorId(),DETAIL,"waiting for the original snapshot session to stop was interrupted"),stopping);
            } catch (ExecutionException failed) {
                if(failed.getCause() instanceof RuntimeException runtime)throw runtime;
                if(failed.getCause() instanceof Error error)throw error;
                throw new IllegalStateException("unexpected snapshot cleanup failure",failed.getCause());
            } catch (TimeoutException stopping) {
                throw new SnapshotSession.PendingClose(ConnectorError.CAPTURE_FAILED,
                        Map.of(CONNECTOR,connector.connectorId(),DETAIL,"the original snapshot session is still ending; retry its close"),
                        stopping, ending);
            }
        }

    }

    @Override
    public Map<String, Map<Op, CdcEventCapability>> cdcCapabilities(CaptureConfig config, CaptureStart start) {
        return cdcCapabilities(config, start, null);
    }

    /** Probes an unopened reader with its empty private map and the original deployment's global notes. */
    public Map<String, Map<Op, CdcEventCapability>> cdcCapabilitiesWithGlobalNotes(CaptureConfig config, CaptureStart start,
            io.tapstate.spi.store.RequiredNoteStore notes, io.tapstate.spi.store.RequiredNoteScope global, Runnable active) {
        var read = new ScopedDurableStateMap(notes.guardedBy(active), global, List.of(), false, active);
        return cdcCapabilities(config, start, read);
    }

    private Map<String, Map<Op, CdcEventCapability>> cdcCapabilities(CaptureConfig config, CaptureStart start,
            io.tapdata.entity.utils.cache.KVMap<Object> globalNotes) {
        if (config.streams().isEmpty()) return Map.of();
        try (var connector = openConfigured(config, config.node(), config.sharedNotes())) {
            var callback = connector.functions().getCdcEventCapabilitiesFunction();
            if (callback == null || connector.functions().getStreamReadFunction() == null
                    || (startAt(start) != null && connector.functions().getTimestampToStreamOffsetFunction() == null)) {
                return Map.of();
            }
            var context = connector.context();
            context.setStateMap(new PdkCdcCapabilityProbe.ReadOnlyNotes(context.getStateMap()));
            context.setGlobalStateMap(new PdkCdcCapabilityProbe.ReadOnlyNotes(
                    globalNotes == null ? context.getGlobalStateMap() : globalNotes));
            return connector.underLoader(() -> {
                boolean resumed = start instanceof CaptureStart.Resume;
                var resume = resumed ? ((CaptureStart.Resume) start).position() : null;
                var offset = readerOffset(connector, resumeOffset(connector, resume), resumed, false);
                if (resumed && offset == null) return Map.of();
                var request = PdkCdcCapabilityProbe.request(config.streams(), start, offset, cutoff(start), BATCH_SIZE);
                return PdkCdcCapabilityProbe.resolve(config.streams(), callback.probe(context, request));
            });
        } catch (TapstateException | io.tapdata.exception.TapCodeException unavailable) {
            return Map.of();
        } catch (InterruptedException cancelled) {
            Thread.currentThread().interrupt();
            return Map.of();
        } catch (RuntimeException | Error failure) {
            throw failure;
        } catch (Throwable failure) {
            throw new TapstateException(ConnectorError.CAPTURE_FAILED,
                    Map.of(CONNECTOR, config.connectorId(), DETAIL, "the CDC capability probe failed"), null);
        }
    }

    /**
     * {@inheritDoc}
     *
     * <p>A {@link CaptureStart.Resume} is read back into the object the connector issued and handed to its
     * stream read as the position to pick up from; a {@link CaptureStart.Present} samples the connector's
     * current position instead, so the tail begins at now because the caller asked for now. The token
     * itself never reaches a connector: it is this adapter's rendering of the connector's own offset, and
     * a connector only accepts one of those back.
     *
     * <p>A recorded position this connector can no longer read is a coded refusal, raised before anything
     * is opened. Beginning at the present instead would be the silent form of the same failure — every
     * change made since the position was recorded dropped, with nothing thrown and nothing logged.
     *
     * <p>The subscription's {@link Subscription#acknowledge acknowledge} records the position and returns;
     * the stream's next delivery hands it to the connector's flush function, on the connector's own delivery
     * thread, and reports the outcome to {@code listener} -- see {@code Acknowledgements}.
     */
    @Override
    public Subscription cdc(CaptureConfig config, CaptureStart start, CaptureListener listener) {
        return startCdc(config, start, listener, null);
    }

    @Override
    public Subscription cdc(CaptureConfig config, CaptureStart start, CaptureListener listener,
            CdcCapabilitiesObserver observer) {
        return startCdc(config, start, listener, Objects.requireNonNull(observer, "observer"));
    }

    private Subscription startCdc(CaptureConfig config, CaptureStart start, CaptureListener listener,
            CdcCapabilitiesObserver observer) {
        OracleLogMinerIdentifiers.validateConfigured(config);
        ConnectorRef reference;
        PdkConnector opened;
        var owner = StreamOwner.of(config);
        try {
            requireAvailable(owner);
            retryFailedOpenCleanup(owner);
            reference = provisioner.resolve(config.connectorId());
            // Provisioning may have raced a close on the same source.
            requireAvailable(owner);
            opened = openConfigured(config, config.node(), config.sharedNotes(), reference);
        } catch (RuntimeException | Error failure) {
            openingFailed(null, failure);
            throw failure;
        }
        PdkConnector connector = observed(opened, "stream");
        StreamReadFunction stream;
        SourcePosition resumePosition = start instanceof CaptureStart.Resume resume ? resume.position() : null;
        Object resumeAt;
        try {
            stream = requireFunction(connector.functions().getStreamReadFunction());
            // A start named as an instant is one only the source can resolve, and whether it can at all is
            // knowable here, from the functions it registered, before a connection is opened. Refusing now
            // is the point: the two ways of carrying on without that function -- begin at the present, or
            // begin at the source's oldest -- both yield a stream that runs, reports healthy and reads a
            // different span than the caller asked for, which is the failure this whole start exists to
            // make impossible. A connector that lacks it is not a source that broke, so this is a refusal
            // to whoever asked rather than an error delivered later on the stream's channel.
            if (startAt(start) != null && connector.functions().getTimestampToStreamOffsetFunction() == null) {
                throw new TapstateException(ConnectorError.CAPABILITY_MISSING,
                        Map.of(CONNECTOR, connector.connectorId(),
                                "capability", "timestamp-to-stream-offset"), null);
            }
            // Read the recorded position back here, on the caller's thread, rather than inside the stream
            // loop: the loop's catch-all delivers everything it catches as a coded connector read failure,
            // which would report "the source failed" for what is really a position this build cannot read.
            // It needs the connector's loader, not an inited connector, so this is the earliest point.
            resumeAt = resumeOffset(connector, resumePosition);
        } catch (RuntimeException e) {
            openingFailed(connector, e);
            connector.close();closeObserver(connector);
            throw e;
        }
        Long startAt = startAt(start);
        // Keep connector initialization and streamRead on the same worker, while waiting for LogMiner's
        // discovery-based preflight before returning a subscription. An unsupported table or column then
        // refuses the start instead of letting the pipeline report RUNNING before its tail fails.
        CompletableFuture<Void> preflight = OracleLogMinerIdentifiers.appliesTo(config) || streamPreparer != null
                ? new CompletableFuture<>() : null;
        CdcDelivery delivery = new CdcDelivery(boundedDeliveries, hostShutdown != null);
        Instant cutoff = cutoff(start);
        var boundary = cutoff == null ? null : new InitialCdcBoundary(cutoff);
        var recovery = new StreamRecovery();
        Acknowledgements acknowledgements = new Acknowledgements(connector, listener,
                connector.functions().getFlushOffsetFunction(), acknowledgeIntervalNanos, nanoClock);
        Thread thread = new Thread(
                () -> streamLoop(connector, config, resumeAt, resumePosition, startAt, listener, stream, preflight,
                        acknowledgements, delivery, recovery, boundary, start, reference, observer),
                "tapstate-cdc-" + connector.connectorId());
        thread.setDaemon(true);
        try {
            // Only worker admission and close registration are serialized. Plugin work stays outside.
            synchronized (closingStreams) {
                requireAvailable(owner);
                for (var pending : pendingPreflights) {
                    if (pending.owner.equals(owner)) {
                        throw preflightStillEnding(pending, "the original preflight has not stopped");
                    }
                }
                thread.start();
            }
        } catch (RuntimeException | Error failure) {
            try (connector) {
                openingFailed(connector, failure);
                throw failure;
            } finally {
                closeObserver(connector);
            }
        }
        try { awaitPreflight(preflight, owner, connector, thread, delivery); }
        catch(RuntimeException | Error failure){recovery.close();openingFailed(connector,failure);closeObserver(connector);throw failure;}
        return cdcSubscription(owner, connector, thread, recovery, acknowledgements, delivery);
    }

    /** Tapstate host shutdown only. Normal subscription cancellation retains its own interrupt policy. */
    public static final class HostShutdown {
        private final Map<CdcDelivery, Runnable> readers = new LinkedHashMap<>();
        private volatile boolean stopping;
        private volatile Long drainDeadline;
        private volatile Long deadline;

        public void bind(PdkCapturePort port) {
            port.hostShutdown = this;
            port.firstSharedEpoch = false;
        }

        /** An original shared epoch has no previously durable position to reopen. */
        public void bindFirstSharedEpoch(PdkCapturePort port) {
            bind(port);
            port.firstSharedEpoch = true;
        }

        public void setDrainDeadline(long limit) {
            drainDeadline = limit;
        }

        synchronized void register(CdcDelivery delivery, Runnable stop) {
            if (stopping) stop.run();
            else {
                delivery.registeredHost.set(this);
                readers.put(delivery, stop);
            }
        }

        synchronized void remove(CdcDelivery delivery) {
            readers.remove(delivery);
        }

        public CompletableFuture<Void> drain() {
            List<CdcDelivery> current;
            synchronized (this) {
                stopping = true;
                current = List.copyOf(readers.keySet());
            }
            return CompletableFuture.allOf(current.stream().map(CdcDelivery::drain)
                    .toArray(CompletableFuture[]::new));
        }

        public void stop(long limit) {
            List<Runnable> stops;
            synchronized (this) {
                setCloseDeadline(limit);
                stops = List.copyOf(readers.values());
            }
            stops.forEach(Runnable::run);
        }

        /** All readers in one host close share the same allowance. Clear it when that close returns. */
        public synchronized void setCloseDeadline(Long limit) {
            long now = System.nanoTime();
            deadline = limit == null ? null : now + Math.min(limit - now, TimeUnit.MILLISECONDS.toNanos(
                    CDC_SHUTDOWN_GRACE_MILLIS + SHUTDOWN_JOIN_MILLIS));
        }

        private long remainingNanos() {
            Long limit = deadline;
            long budget = TimeUnit.MILLISECONDS.toNanos(CDC_SHUTDOWN_GRACE_MILLIS + SHUTDOWN_JOIN_MILLIS);
            return limit == null ? budget : Math.min(budget, Math.max(0L, limit - System.nanoTime()));
        }
    }

    private Subscription cdcSubscription(StreamOwner owner, PdkConnector connector, Thread thread, StreamRecovery recovery,
            Acknowledgements acknowledgements, CdcDelivery delivery) {
        var closing = new CdcClose(owner, connector, thread, delivery);
        if (hostShutdown != null) {
            hostShutdown.register(delivery, () -> closing.attempt(false));
            delivery.registered.complete(null);
        }
        return new Subscription() {
            @Override
            public void acknowledge(SourcePosition durable) {
                acknowledgements.offer(durable);
            }

            @Override
            public void close() {
                recovery.close();closeObserver(connector);acknowledgements.close();
                awaitCdcExit(closing);
            }
        };
    }

    private void awaitCdcExit(CdcClose closing) {
        var ended = closing.attempt(true);
        var connector = closing.connector;
        try {
            if (hostShutdown == null)
                ended.get(CDC_SHUTDOWN_GRACE_MILLIS + SHUTDOWN_JOIN_MILLIS, TimeUnit.MILLISECONDS);
            else ended.get(hostShutdown.remainingNanos(), TimeUnit.NANOSECONDS);
            if (hostShutdown != null) hostShutdown.remove(closing.delivery);
        } catch (TimeoutException waiting) {
            throw new TapstateException(ConnectorError.CAPTURE_FAILED, Map.of(CONNECTOR, connector.connectorId(),
                    DETAIL, "the original capture is still ending; retry its stop"), waiting);
        } catch (InterruptedException stopping) {
            Thread.currentThread().interrupt();
            throw new TapstateException(ConnectorError.CAPTURE_FAILED, Map.of(CONNECTOR, connector.connectorId(),
                    DETAIL, "waiting for the original capture to stop was interrupted"), stopping);
        } catch (ExecutionException failed) {
            closing.observedFailure(ended);
            if(failed.getCause() instanceof RuntimeException runtime)throw runtime;
            if(failed.getCause() instanceof Error error)throw error;
            throw new IllegalStateException("unexpected capture cleanup failure",failed.getCause());
        }
    }

    /** Waits for configured source and host metadata preparation, cleaning up a refusal. */
    private void awaitPreflight(
            CompletableFuture<Void> preflight, StreamOwner owner, PdkConnector connector, Thread thread, CdcDelivery delivery) {
        if (preflight == null) {
            return;
        }
        try {
            preflight.get(preflightTimeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException failure) {
            delivery.cancel();
            var original = streamPreparer != null ? new TapstateException(ConnectorError.CAPTURE_FAILED,
                    Map.of(CONNECTOR,connector.connectorId(),DETAIL,"source metadata preparation timed out after " + preflightTimeout.toMillis() + "ms"),failure)
                    : new TapstateException(ConnectorError.LOGMINER_PREFLIGHT_TIMEOUT,
                    Map.of(CONNECTOR, connector.connectorId(),
                            "timeout", preflightTimeout.toMillis() + "ms"), failure);
            abortPreflightAfter(original, new PendingPreflight(owner, connector, thread, delivery));
            throw original;
        } catch (InterruptedException failure) {
            delivery.cancel();
            var original = new TapstateException(ConnectorError.CAPTURE_FAILED,
                    Map.of(CONNECTOR, connector.connectorId(),
                            DETAIL, "change-capture preflight was interrupted"), failure);
            try { abortPreflightAfter(original, new PendingPreflight(owner, connector, thread, delivery)); }
            finally { Thread.currentThread().interrupt(); }
            throw original;
        } catch (ExecutionException failure) {
            delivery.cancel();
            Throwable cause = failure.getCause();
            var retained = new PendingPreflight(owner, connector, thread, delivery);
            if (deferredPreflightClose.test(cause)) retainPreflight(retained);
            else abortPreflightAfter(cause, retained);
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new IllegalStateException(cause);
        }
    }

    private void abortPreflightAfter(Throwable original, PendingPreflight retained) {
        try { abortPreflight(retained); }
        catch (VirtualMachineError fatal) {
            if (fatal != original) fatal.addSuppressed(original);
            throw fatal;
        } catch (RuntimeException | Error cleanup) {
            if (cleanup != original) original.addSuppressed(cleanup);
        }
    }

    /** Keeps cleanup ownership until both plugin stop and the original worker have actually returned. */
    void abortPreflight(CaptureConfig config, PdkConnector connector, Thread worker, CdcDelivery delivery) {
        abortPreflight(new PendingPreflight(StreamOwner.of(config), connector, worker, delivery));
    }

    private void retainPreflight(PendingPreflight retained) {
        synchronized (closingStreams) { pendingPreflights.add(retained); }
    }

    private void abortPreflight(PendingPreflight retained) {
        retainPreflight(retained);
        awaitPreflightClose(retained, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(SHUTDOWN_JOIN_MILLIS));
        pendingPreflights.remove(retained);
    }

    /** Releases observation and retries failed-open cleanup; subscriptions own their physical shutdown. */
    @Override public void close() {
        operationObserver.close();driveObservers.values().forEach(SourceOperationObserver::close);driveObservers.clear();
        retryFailedOpenCleanup(null);
    }

    // Port close visits every owner. A new open may only drive cleanup for its own source.
    private void retryFailedOpenCleanup(StreamOwner owner) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(SHUTDOWN_JOIN_MILLIS);
        TapstateException failure = null;
        for (var retained : List.copyOf(pendingPreflights)) {
            if (owner != null && !owner.equals(retained.owner)) continue;
            try {
                awaitPreflightClose(retained, deadline);
                pendingPreflights.remove(retained);
            } catch (TapstateException refused) {
                if (failure == null) failure = refused;
                else failure.addSuppressed(refused);
            }
        }
        if (failure != null) throw failure;
    }

    private static void awaitPreflightClose(PendingPreflight retained, long deadline) {
        try { retained.closeAttempt().get(Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS); }
        catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw preflightStillEnding(retained,"waiting for the original preflight cleanup was interrupted");
        } catch (TimeoutException waiting) {
            throw preflightStillEnding(retained,"the original preflight cleanup is still ending; retry its stop");
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof VirtualMachineError fatal) throw fatal;
            throw new TapstateException(ConnectorError.CAPTURE_FAILED, Map.of(CONNECTOR, retained.connectorId(),
                    DETAIL, "the original preflight cleanup could not be proved"), failed.getCause());
        }
    }

    private static TapstateException preflightStillEnding(PendingPreflight retained,String detail) {
        return new TapstateException(ConnectorError.CAPTURE_FAILED,Map.of(CONNECTOR,retained.connectorId(),DETAIL,detail),null);
    }

    /** Freeze the note owner at admission, including the source coordinate for an unscoped read. */
    private record StreamOwner(String shared, PipelineNode node, String coordinate) {
        static StreamOwner of(CaptureConfig config) {
            if (config.sharedNotes() != null) return new StreamOwner(config.sharedNotes().sharedBy(), null, null);
            if (config.node() != null) return new StreamOwner(null, config.node(), null);
            String coordinate = config.directCoordinate() != null ? config.directCoordinate()
                    : SourceCaptureIdentity.resolve(config.connectorId(), config.settings(), null, config.nodeConfig());
            return new StreamOwner(null, null, coordinate);
        }
    }

    private void requireAvailable(StreamOwner owner) {
        for (var closing : closingStreams) {
            if (closing.owner.equals(owner)) {
                throw new TapstateException(ConnectorError.CAPTURE_FAILED, Map.of(CONNECTOR,
                        closing.connector.connectorId(), DETAIL, "the original capture has not stopped; release is unconfirmed"), null);
            }
        }
    }

    /** An open cannot retry a failed subscription stop. Only the original handle owns that operation. */
    private final class CdcClose {
        private final StreamOwner owner;
        private final PdkConnector connector;
        private final Thread worker;
        private final CdcDelivery delivery;
        private CompletableFuture<Void> current;
        // Published to the next caller by completion of the current attempt.
        private boolean retryable;
        private boolean stopped;
        private boolean failureObserved;

        CdcClose(StreamOwner owner, PdkConnector connector, Thread worker, CdcDelivery delivery) {
            this.owner = owner;
            this.connector = connector;
            this.worker = worker;
            this.delivery = delivery;
        }

        synchronized void observedFailure(CompletableFuture<Void> failed) {
            // A late waiter on an older attempt cannot authorize a retry of a newer failure.
            if (current == failed) failureObserved = true;
        }

        synchronized CompletableFuture<Void> attempt(boolean explicitClose) {
            boolean first = current == null;
            if (first) {
                synchronized (closingStreams) { closingStreams.add(this); }
                delivery.cancel();
            } else if (!explicitClose || !failureObserved || !retryable) {
                return current;
            }
            failureObserved = false;
            retryable = false;
            var result = new CompletableFuture<Void>();
            current = result;
            var cleanup = new Thread(() -> finish(first, result), "tapstate-cdc-ending-" + connector.connectorId());
            cleanup.setDaemon(true);
            cleanup.start();
            return result;
        }

        private void stopPlugin() {
            // A loader restoration failure must never inherit permission to retry a plugin failure.
            var approved = new AtomicReference<Throwable>();
            try {
                connector.stopForCleanup(approved::set);
            } catch (Throwable failure) {
                retryable = failure == approved.get();
                if (failure instanceof Error error) throw error;
                String detail = retryable ? "the original capture failed to stop; retry its close"
                        : "the original capture failed to stop; release is unconfirmed";
                throw new TapstateException(ConnectorError.CAPTURE_FAILED, Map.of(CONNECTOR, connector.connectorId(),
                        DETAIL, detail), failure);
            }
        }

        // Preserve the original grace period once. A failed stop can itself be keeping the worker alive.
        @SuppressWarnings("java:S2142")
        private void finish(boolean first, CompletableFuture<Void> result) {
            boolean interrupted = false;
            try {
                if (first) {
                    joinQuietly(worker, CDC_SHUTDOWN_GRACE_MILLIS);
                    if (worker.isAlive()) worker.interrupt();
                }
                if (!stopped) {
                    stopPlugin();
                    stopped = true;
                    while (worker.isAlive()) {
                        try { worker.join(); }
                        catch (InterruptedException stopping) { interrupted = true; }
                    }
                    delivery.awaitDrained();
                }
                try {
                    connector.close();
                } catch (TapstateException failure) {
                    retryable = failure.code() == ConnectorError.TLS_MATERIAL_CLEANUP_FAILED;
                    throw failure;
                }
                closingStreams.remove(this);
                result.complete(null);
            } catch (RuntimeException | Error failure) {
                result.completeExceptionally(failure);
            } finally {
                if (interrupted) Thread.currentThread().interrupt();
            }
        }
    }

    /** Cancels at the consumer boundary without interrupting the source cursor's cleanup. */
    static final class CdcDelivery {
        private final Set<Thread> active = new HashSet<>();
        private final CompletableFuture<Void> registered;
        private final ReentrantLock staging;
        private volatile boolean closed;

        private final AtomicReference<HostShutdown> registeredHost = new AtomicReference<>();
        private CompletableFuture<Void> draining;
        // A resolver can be revoked without waiting for plugin exit. A writer cannot.
        private boolean resolvingAnchor;

        synchronized boolean reserveAnchor(HostShutdown host) {
            if (closed || draining != null || host.stopping) return false;
            resolvingAnchor = true;
            return true;
        }

        synchronized void abandonAnchor() {
            resolvingAnchor = false;
            completeDrain();
        }

        private void completeDrain() {
            if (draining != null && !resolvingAnchor && active.isEmpty()) draining.complete(null);
        }

        private static final String CAPTURE_CLOSED = "the change capture was closed";
        // Match only refusals issued by this delivery, even when the source also uses cancellation.
        private CancellationException drainStarted;

        synchronized boolean refusedByHost(Throwable failure) {
            // A reader may relay the callback rejection in a plain wrapper. Keep typed source failures visible.
            Throwable refusal = failure.getClass() == RuntimeException.class && failure.getSuppressed().length == 0
                    ? failure.getCause() : failure;
            return drainStarted != null && refusal instanceof CancellationException && refusal.getCause() == drainStarted
                    && refusal.getSuppressed().length == 0;
        }

        synchronized CompletableFuture<Void> drain() {
            if (draining == null) {
                draining = new CompletableFuture<>();
                drainStarted = new CancellationException("the host started draining capture callbacks");
            }
            completeDrain();
            return draining;
        }

        CdcDelivery() { this(false); }

        CdcDelivery(boolean bounded) { this(bounded, false); }

        private CdcDelivery(boolean bounded, boolean waitForHost) {
            staging = bounded ? new ReentrantLock(true) : null;
            registered = waitForHost ? new CompletableFuture<>() : CompletableFuture.completedFuture(null);
        }

        synchronized boolean cancel() {
            if (closed) {
                return false;
            }
            closed = true;
            abandonAnchor();
            registered.complete(null);
            // Wake a listener blocked on downstream capacity, including connector-owned delivery threads.
            active.forEach(Thread::interrupt);
            return true;
        }

        // An interrupted cleanup still owns active callbacks; restore the flag after the drain barrier.
        @SuppressWarnings("java:S2142")
        void awaitDrained() {
            boolean interrupted = false;
            synchronized (this) {
                while (!active.isEmpty()) {
                    try { wait(); } catch (InterruptedException stopping) { interrupted = true; }
                }
            }
            if (interrupted) Thread.currentThread().interrupt();
        }

        void accept(Runnable batch) {
            accept(batch, null);
        }

        // Called under the delivery lock. The host can stop admission before it visits this reader.
        private void requireCallbackAdmission() {
            HostShutdown host = registeredHost.get();
            if (draining == null && (host == null || !host.stopping)) return;
            if (draining == null) drain();
            var cancelled = new CancellationException(CAPTURE_CLOSED);
            cancelled.initCause(drainStarted);
            throw cancelled;
        }

        private boolean accept(Runnable batch, HostShutdown reservedAnchor) {
            if (staging != null && staging.isHeldByCurrentThread())
                throw new IllegalStateException("a connector reentered its own bounded delivery");
            Thread current = Thread.currentThread();
            synchronized (this) {
                // A normal return could let the source commit an undelivered batch.
                if (reservedAnchor != null) {
                    Long limit = reservedAnchor.drainDeadline;
                    // On expiry leave the reservation pending until the host requests cancellation.
                    if (closed || !resolvingAnchor || limit != null && limit - System.nanoTime() <= 0) return false;
                    resolvingAnchor = false;
                } else {
                    requireCallbackAdmission();
                }
                if (closed) throw new CancellationException(CAPTURE_CLOSED);
                active.add(current);
            }
            try {
                stage(staging, () -> {
                    if (closed) throw new CancellationException(CAPTURE_CLOSED);
                    batch.run();
                });
                if (closed) {
                    throw new CancellationException(CAPTURE_CLOSED);
                }
                return true;
            } finally {
                synchronized (this) {
                    active.remove(current);
                    completeDrain();
                    notifyAll();
                    if (closed) {
                        // Our listener wake-up must not prevent a connector's finally block doing I/O.
                        Thread.interrupted();
                    }
                }
            }
        }
    }

    private static void stage(ReentrantLock staging, Runnable batch) {
        if (staging == null) { batch.run(); return; }
        if (staging.isHeldByCurrentThread()) throw new IllegalStateException("a connector reentered its own bounded delivery");
        try {
            staging.lockInterruptibly();
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            throw new CancellationException("the original capture delivery was interrupted");
        }
        try { batch.run(); }
        finally { staging.unlock(); }
    }

    private void requireBatchSize(PdkConnector connector, int size) {
        if (boundedDeliveries && size > BATCH_SIZE)
            throw new TapstateException(ConnectorError.PROJECTION_FAILED, Map.of(CONNECTOR, connector.connectorId(), DETAIL,
                    "callback delivered " + size + " events; the requested maximum is " + BATCH_SIZE), null);
    }

    private void requireCdcBatchSize(PdkConnector connector, List<TapEvent> events) {
        if (!boundedDeliveries || events.size() <= BATCH_SIZE) return;
        int changes = 0;
        for (TapEvent event : events) {
            if (!(event instanceof ControlEvent)) requireBatchSize(connector, ++changes);
        }
    }

    @Override
    public ConnectionReport testConnection(CaptureConfig config) {
        PdkConnector connector = openUnscoped(config);
        try {
            Probe probe = read(connector, () -> probe(connector, config));
            DiscoveredSchema schema = toDiscoveredSchema(probe.tables());
            List<Envelope> sample = decodeSnapshot(connector, probe.sample(), byId(probe.tables()));
            return new ConnectionReport(schema, sample);
        } finally {
            connector.stopQuietly();
            connector.close();
        }
    }

    @Override
    public DiscoveredSchema discoverSchema(CaptureConfig config) {
        PdkConnector connector = openUnscoped(config);
        try {
            List<TapTable> tables = read(connector, () -> discover(connector, config.streams()));
            return toDiscoveredSchema(tables);
        } finally {
            connector.stopQuietly();
            connector.close();
        }
    }

    /**
     * {@inheritDoc}
     *
     * <p>The connector is opened over the notes a read over {@code config} opens -- the physical capture's for
     * a shared one, carried over from its earlier nodes' where it never took them over, and the node's own for
     * a source read directly -- so its release function finds what it recorded there, a replication slot's
     * name, say, and lets go of that on the source. A connector that registered no release function set
     * nothing up there that it knows to let go of.
     *
     * <p>What the notes name on the source is read before the connector is asked, so that the release can be
     * said, and a release the source refuses can still say what is left there to remove by hand. Which notes
     * name such a thing is the connector's own knowledge; {@link #NOTES_NAMING_SOURCE_RESOURCES} lists what is
     * known of it, and a connector keeping nothing under it is still released and answered for, only without
     * the names.
     *
     * <p>The connector is driven on a thread of its own and waited for a bounded time. One that has not
     * answered by then is answered for as a refusal and left to finish, or not, by itself -- without its notes:
     * from then on they refuse it, because they are the caller's to drop, and a run started over the same
     * source since may be keeping its own in them.
     */
    @Override
    public Optional<TapstateException> release(CaptureConfig config) {
        return release(config, PipelineNode.Purpose.CAPTURE);
    }

    /** Release keeps the original connector purpose without changing its logical node identity. */
    public Optional<TapstateException> release(CaptureConfig config, PipelineNode.Purpose purpose) {
        return release(config,purpose,false);
    }

    /** Uses only the saved original policy and artifact; a clearing stop cannot turn retention on. */
    public boolean automaticallyClearsPrivatePostgres(io.tapstate.spi.store.RequiredNoteOrigin origin) {
        if(!origin.connectorId().equals("postgres"))throw new IllegalArgumentException("private PostgreSQL origin required");
        var ref=provisioner.resolve(origin.connectorId(),origin.artifactHash());
        var retained = ConnectorNoteOrigin.pipelineSettings(origin);
        var settings = retained == null
                ? ConfigTypeCoercion.coerce(origin.connectorId(), ref.spec(), ConnectorNoteOrigin.settings(origin))
                : retained.connection();
        Object policy=settings.get("autoClearSlot");
        if(policy==null)return true;
        if(policy instanceof Boolean flag)return flag;
        throw new IllegalStateException("the PostgreSQL slot policy was not coerced");
    }

    private static final java.util.concurrent.ConcurrentHashMap<String, Boolean> RELEASE_CAPABILITY_CACHE =
            new java.util.concurrent.ConcurrentHashMap<>();

    /** Returns true only when this exact connector artifact was already proven to have no external release hook. */
    public static boolean knownWithoutExternalRelease(String connectorId, String artifactHash) {
        if (connectorId == null || artifactHash == null || artifactHash.isBlank()) {
            return false;
        }
        return Boolean.FALSE.equals(RELEASE_CAPABILITY_CACHE.get(connectorId + "\0" + artifactHash));
    }

    /** Verifies the exact original private slot before its necessary notes can be retired. */
    public Optional<TapstateException> releasePrivatePostgresSlot(CaptureConfig config) {
        if(!config.connectorId().equals("postgres") || config.sharedNotes()!=null || noteScopes==null)
            throw new IllegalArgumentException("private PostgreSQL capture notes required");
        return release(config,PipelineNode.Purpose.CAPTURE,true);
    }

    private Optional<TapstateException> release(CaptureConfig config,PipelineNode.Purpose purpose,boolean verifyPrivateSlot) {
        Objects.requireNonNull(config, "config"); Objects.requireNonNull(purpose, "purpose");
        if ((purpose != PipelineNode.Purpose.CAPTURE && stateStore != null)
                || (purpose != PipelineNode.Purpose.CAPTURE && config.sharedNotes() != null)) {
            throw new IllegalArgumentException("only capture notes may use a shared or legacy state store");
        }
        if ((stateStore == null && noteScopes == null) || (config.node() == null && config.sharedNotes() == null)) {
            // Nothing was kept anywhere a later drive could read it, so nothing was set up through it either.
            return Optional.empty();
        }
        FencedStateStore notes = stateStore == null ? null : new FencedStateStore(stateStore);
        java.util.concurrent.atomic.AtomicBoolean releaseActive = new java.util.concurrent.atomic.AtomicBoolean(true);
        ConnectorNoteScopes releaseScopes = noteScopes == null ? null : noteScopes.guardedBy(() -> {
            if (!releaseActive.get()) {
                throw new TapstateException(io.tapstate.spi.store.IoError.NOTE_SCOPE_UNAVAILABLE, Map.of(), null);
            }
        });
        AtomicReference<List<String>> named = new AtomicReference<>();
        CompletableFuture<Void> released = new CompletableFuture<>();
        Thread thread = new Thread(() -> {
            try {
                String connectorId = config.connectorId();
                Map<String, Object> settings = config.settings();
                ConnectorRef reference;
                ConnectorNoteScopes connectorScopes = releaseScopes;
                if (releaseScopes == null) {
                    reference = provisioner.resolve(connectorId);
                } else {
                    String namespace = config.sharedNotes() == null ? ConnectorStateNamespace.of(config.node(), purpose)
                            : ConnectorStateNamespace.ofShared(config.sharedNotes().sharedBy());
                    var scope = releaseScopes.open(namespace);
                    var origin = releaseScopes.store().origin(scope);
                    connectorId = origin.connectorId();
                    settings = ConnectorNoteOrigin.settings(origin);
                    reference = provisioner.resolveRetained(releaseScopes.store(), scope, origin);
                    connectorScopes = BoundConnectorNoteScopes.pin(releaseScopes, scope);
                }
                PdkConnector connector = PdkConnector.open(connectorId, reference, settings, config.node(), notes,
                        config.sharedNotes(), connectorScopes, purpose);
                try {
                    ReleaseExternalFunction release = connector.functions().getReleaseExternalFunction();
                    recordReleaseCapability(connectorId, reference, release != null);
                    if (verifyPrivateSlot || release != null) {
                        var releaseContext = new ConnectorReleaseContext(
                                connectorId, reference, settings, config, connectorScopes, releaseScopes);
                        runConnectorRelease(releaseContext, connector, release, verifyPrivateSlot, named);
                    }
                } finally {
                    connector.stopQuietly();
                    connector.close();
                }
                released.complete(null);
            } catch (Throwable failure) {
                released.completeExceptionally(failure);
                if (failure instanceof VirtualMachineError fatal) {
                    throw fatal;
                }
            }
        }, "tapstate-release-" + config.connectorId());
        thread.setDaemon(true);
        thread.start();
        Throwable failure;
        try {
            released.get(releaseTimeout.toNanos(), TimeUnit.NANOSECONDS);
            return Optional.empty();
        } catch (ExecutionException refused) {
            failure = refused.getCause();
            if (failure instanceof VirtualMachineError fatal) {
                throw fatal;
            }
        } catch (TimeoutException silent) {
            releaseActive.set(false);
            if (notes != null) notes.fence();
            thread.interrupt();
            failure = new TimeoutException("the source did not answer within " + releaseTimeout.toMillis() + " ms");
        } catch (InterruptedException interrupted) {
            releaseActive.set(false);
            if (notes != null) notes.fence();
            thread.interrupt();
            Thread.currentThread().interrupt();
            failure = interrupted;
        } finally {
            releaseActive.set(false);
        }
        List<String> left = named.get();
        return Optional.of(new TapstateException(ConnectorError.RELEASE_FAILED,
                Map.of(CONNECTOR, config.connectorId(), DETAIL, detail(failure),
                        "resources", left == null ? "whatever its notes name, which could not be read"
                                : left.isEmpty() ? "nothing its notes name" : String.join(", ", left)),
                failure));
    }

    private static void recordReleaseCapability(String connectorId, ConnectorRef reference, boolean hasRelease) {
        if (reference != null && reference.contentHash() != null && !reference.contentHash().isBlank()) {
            RELEASE_CAPABILITY_CACHE.put(connectorId + "\0" + reference.contentHash(), hasRelease);
        }
    }

    private record ConnectorReleaseContext(String connectorId, ConnectorRef reference, Map<String, Object> settings,
            CaptureConfig config, ConnectorNoteScopes connectorScopes, ConnectorNoteScopes releaseScopes) {}

    private static void runConnectorRelease(ConnectorReleaseContext context, PdkConnector connector,
            ReleaseExternalFunction release, boolean verifyPrivateSlot,
            AtomicReference<List<String>> named) throws Throwable {
        Object savedSlot = verifyPrivateSlot ? connector.context().getStateMap().get("tapdata_pg_slot") : null;
        if (verifyPrivateSlot && (!(savedSlot instanceof String slot) || slot.isBlank())) {
            throw new IllegalStateException("the original PostgreSQL slot is not recorded");
        }
        List<String> names = namedOnTheSource(connector);
        named.set(names);
        if (release != null) {
            if (LOG.isInfoEnabled()) {
                LOG.info("connector {} is letting go of what it set up on its source to read changes ({})",
                        context.connectorId(), names.isEmpty() ? "nothing its notes name" : String.join(", ", names));
            }
            connector.underLoader(() -> {
                if (context.releaseScopes() != null) context.releaseScopes().requireActive();
                release.release(connector.context());
                return null;
            });
        }
        if (verifyPrivateSlot) {
            verifyPrivateSlotAbsent(context.connectorId(), context.reference(), context.settings(),
                    context.config(), context.connectorScopes(), (String) savedSlot);
        }
    }

    private static void verifyPrivateSlotAbsent(String connectorId,ConnectorRef reference,Map<String,Object> settings,
            CaptureConfig config,ConnectorNoteScopes scopes,String slot) throws Throwable {
        PdkConnector reader=PdkConnector.open(connectorId,reference,settings,config.node(),null,null,scopes,PipelineNode.Purpose.CAPTURE);
        try {
            reader.underLoader(() -> {reader.connector().init(reader.context());return null;});
            var query=reader.functions().getRunRawCommandFunction();
            if(query==null)throw new IllegalStateException("the PostgreSQL slot verification function is unavailable");
            var table=new io.tapdata.entity.schema.TapTable("private_slot_verification")
                    .add(new io.tapdata.entity.schema.TapField("slot_count","bigint"));
            reader.fillFieldTypes(table);
            var rows=new java.util.ArrayList<io.tapdata.entity.event.TapEvent>();var callbacks=new int[1];
            String sql="SELECT COUNT(*) AS slot_count FROM pg_catalog.pg_replication_slots WHERE slot_name='"+slot.replace("'","''")+"'";
            reader.underLoader(() -> {query.run(reader.context(),sql,table,2,events -> {
                callbacks[0]++;if(events==null)throw new IllegalStateException("the slot query returned no rows");rows.addAll(events);
            });return null;});
            if(callbacks[0]!=1 || rows.size()!=1 || !(rows.getFirst() instanceof io.tapdata.entity.event.dml.TapInsertRecordEvent row)
                    || row.getAfter()==null || !(row.getAfter().get("slot_count") instanceof Number count)
                    || new java.math.BigDecimal(count.toString()).signum()!=0)
                throw new IllegalStateException("the original PostgreSQL slot is not confirmed absent");
        } finally {
            try {reader.stopForCleanup();} finally {reader.close();}
        }
    }

    /**
     * What the notes kept under {@code namespaces} name on the source, for a caller that has no connector to open
     * over them -- one clearing a capture nothing defined reads any more. Best effort: a value that cannot be read
     * is passed over, because this only ever feeds what is said.
     */
    public static List<String> namedIn(KeyedStateStore store, List<String> namespaces) {
        Objects.requireNonNull(store, "store");
        java.util.LinkedHashSet<String> named = new java.util.LinkedHashSet<>();
        for (String namespace : namespaces) {
            for (String key : NOTES_NAMING_SOURCE_RESOURCES) {
                try {
                    store.load(namespace, key).map(ConnectorStateCodec::decode).map(String::valueOf)
                            .ifPresent(named::add);
                } catch (RuntimeException unreadable) {
                    // Only the warning loses this name.
                }
            }
        }
        return List.copyOf(named);
    }

    /** What {@code connector}'s notes name on its source, read as its own drive would read them. */
    private static List<String> namedOnTheSource(PdkConnector connector) {
        List<String> named = new ArrayList<>();
        for (String key : NOTES_NAMING_SOURCE_RESOURCES) {
            try {
                Object value = connector.context().getStateMap().get(key);
                if (value != null) {
                    named.add(String.valueOf(value));
                }
            } catch (RuntimeException unreadable) {
                // Only the refusal loses this name; the release itself goes ahead either way.
            }
        }
        return List.copyOf(named);
    }

    /**
     * The notes a release reads and writes through, for as long as its caller waits on it. Once the caller has
     * given up, every access refuses, so a connector still running past that point can neither bring back
     * notes the caller has dropped since nor read ones a later run has started keeping.
     */
    private static final class FencedStateStore implements KeyedStateStore {

        private final KeyedStateStore store;
        private volatile boolean fenced;

        private FencedStateStore(KeyedStateStore store) {
            this.store = store;
        }

        void fence() {
            fenced = true;
        }

        private KeyedStateStore store() {
            if (fenced) {
                throw new IllegalStateException("the release was given up on, and its notes are no longer its own");
            }
            return store;
        }

        @Override
        public Optional<byte[]> load(String namespace, String key) {
            return store().load(namespace, key);
        }

        @Override
        public Map<String, byte[]> loadAll(String namespace, java.util.Collection<String> keys) {
            return store().loadAll(namespace, keys);
        }

        @Override
        public void save(String namespace, String key, byte[] state) {
            store().save(namespace, key, state);
        }

        @Override
        public Optional<byte[]> saveIfAbsent(String namespace, String key, byte[] state) {
            return store().saveIfAbsent(namespace, key, state);
        }

        @Override
        public void delete(String namespace, String key) {
            store().delete(namespace, key);
        }

        @Override
        public void dropNamespace(String namespace) {
            store().dropNamespace(namespace);
        }

        @Override
        public long count(String namespace) {
            return store().count(namespace);
        }
    }

    // ---- drive helpers ---------------------------------------------------------------------------

    /**
     * Opens the connector for a drive that keeps notes: the node on the config says where they belong,
     * so the full load and the change tail of one run file under one name and read each other's.
     */
    private PdkConnector open(CaptureConfig config) {
        return open(config, config.node(), config.sharedNotes());
    }

    /**
     * Opens the connector for a drive that keeps nothing. A connection test and a schema discovery each
     * live for the single call that made them, so there is no later drive for anything they wrote to be
     * read back by — filing it would leave a record with no reader. The node is ignored here rather than
     * assumed absent: whether these two scope state is decided at this seam, not by what a caller
     * happened to put on the config.
     */
    private PdkConnector openUnscoped(CaptureConfig config) {
        return open(config, null, null);
    }

    private PdkConnector open(CaptureConfig config, PipelineNode node, SharedNotes notes) {
        if (!pendingPreflights.isEmpty()) retryFailedOpenCleanup(StreamOwner.of(config));
        return openConfigured(config, node, notes);
    }

    private PdkConnector openConfigured(CaptureConfig config, PipelineNode node, SharedNotes notes) {
        return openConfigured(config, node, notes, provisioner.resolve(config.connectorId()));
    }

    private PdkConnector openConfigured(CaptureConfig config, PipelineNode node, SharedNotes notes,
            ConnectorRef reference) {
        if (node != null || notes != null) {
            return PdkConnector.openPipelineSource(config.connectorId(), reference,
                    config.settings(), config.nodeConfig(), node, stateStore, notes, noteScopes);
        }
        return PdkConnector.open(config.connectorId(), reference, config.settings(), null, stateStore, null, null);
    }

    /**
     * Inits the connector once, discovers its tables, samples the seam, then batch-reads the configured
     * streams (or every discovered stream) into {@code reading}, a batch at a time as the connector hands
     * them over.
     *
     * <p>The seam is sampled <em>before</em> the first row is read, which is what makes the join to the
     * change tail gapless. A change made while the snapshot runs then falls after the seam and is
     * re-delivered by the tail, and the idempotent write downstream absorbs that overlap. Sampled after
     * the read instead, every change made during it would fall before the seam and never be delivered at
     * all -- the same shape of loss, but silent. It is handed over the moment it is taken, rather than
     * with the rows, because it is only the right position while it is the one taken before the first row.
     *
     * <p>Each of the connector's batches is decoded when it is taken, against the tables it was read from --
     * not here, inside the connector's own read loop, where a refusal would be the connector's to wrap or to
     * swallow before it reached anybody. A connector's own way back from a converted value reads the column's
     * declared type to decide what to rebuild, so a row decoded without its table can be written to a target
     * of the same kind and still land as text.
     */
    private Void batchRead(PdkConnector connector, CaptureConfig config, BatchReadFunction batch,
            PdkCaptureBatch reading, boolean sampleSeam) throws Throwable {
        PreparedSnapshot snapshot = prepareSnapshot(connector, config, sampleSeam);
        reading.seamSampled(snapshot.seam());
        List<String> streams = config.streams().isEmpty()
                ? new ArrayList<>(snapshot.discovered().keySet()) : config.streams();
        for (String stream : streams) {
            readTable(connector, snapshot, stream, batch, reading);
        }
        return null;
    }

    private static TapstateException snapshotPreparationUnavailable(CaptureConfig config, String reason) {
        return new TapstateException(ConnectorError.SNAPSHOT_PREPARATION_UNAVAILABLE,
                Map.of(CONNECTOR, config.connectorId(), "reason", reason), null);
    }

    private PreparedSnapshot prepareSnapshot(PdkConnector connector, CaptureConfig config, boolean sampleSeam)
            throws Throwable {
        operation(connector,SourceOperationObserver.Capability.INITIALIZE, () -> { connector.connector().init(connector.context()); return null; });
        // A connector builds its read from the table's own columns, so it is handed the table as
        // discovered - with its fields - not a bare name. Discovery does not re-init: init has run.
        Map<String, TapTable> discovered = byId(operation(connector,SourceOperationObserver.Capability.METADATA_READ, () -> discoverTables(connector, config.streams())));
        discovered.values().forEach(connector::fillFieldTypes);
        var frozen = PdkSourceModels.freeze(connector, discovered);
        connector.context().setTableMap(tableMap(frozen.tables()));
        // Position discovery may inspect the selected tables too. Populate their context first, while
        // still sampling before any snapshot row is read so the snapshot-to-stream transition has no gap.
        // With no tail, skip position discovery: it may create a slot that nothing will consume or confirm.
        return new PreparedSnapshot(frozen.tables(), frozen.declared(),
                sampleSeam ? position(connector, startOffset(connector, null)) : Optional.empty());
    }

    private void readTable(PdkConnector connector, PreparedSnapshot snapshot, String stream,
            BatchReadFunction batch, PdkCaptureBatch reading) throws Throwable {
        TapTable table = snapshot.discovered().get(stream);
        if (table == null) {
            throw new IllegalStateException(
                    "stream " + stream + " was requested but the connector did not discover it");
        }
        LOG.info("Snapshot read started for table {}", stream);
        java.util.concurrent.atomic.LongAdder eventsRead = new java.util.concurrent.atomic.LongAdder();
        var acceptedOffset = new AtomicReference<Object>();
        var acceptedRows = new AtomicBoolean();
        var handoffFailed = new AtomicBoolean();
        var staging = boundedDeliveries ? new ReentrantLock(true) : null;
        var boundedFailure = new AtomicReference<Throwable>();
        RetryWindow.execute(() -> readRetries.apply(RetrySettingsStore.SNAPSHOT_READ),
                failure -> {
                    boolean replay = acceptedRows.get() && acceptedOffset.get() == null;
                    if (handoffFailed.get() || (replay && !replayableSnapshot.test(stream))) return Optional.empty();
                    reading.rememberRetryFailure(failure);
                    return PdkReadRetry.prepare(connector, PDKMethod.SOURCE_BATCH_READ, failure);
                },
                () -> {
                    if (reading.isClosed() || Thread.currentThread().isInterrupted()) {
                        throw new CancellationException("the snapshot table was closed");
                    }
                    connector.requireActive();
                }, () -> operation(connector, stream, SourceOperationObserver.Capability.SNAPSHOT_READ, () -> {
                    batch.batchRead(connector.context(), table, acceptedOffset.get(), BATCH_SIZE, (events, offset) -> {
                        if (events.isEmpty()) return;
                        try {
                            stage(staging, () -> {
                                if (reading.isClosed()) throw new CancellationException("the snapshot table was closed");
                                requireNoDeliveryFailure(boundedFailure);
                                try {
                                    requireBatchSize(connector, events.size());
                                    // Keep the complete accepted batch in the read-ahead queue across attempts.
                                    List<TapEvent> handed = new ArrayList<>(events);
                                    reading.rowsRead(() -> decodeSnapshotRows(connector, handed, snapshot.declared()));
                                    acceptedRows.set(true);
                                    acceptedOffset.set(offset);
                                    eventsRead.add(handed.size());
                                } catch (RuntimeException | Error stopped) {
                                    if (boundedDeliveries) boundedFailure.compareAndSet(null, stopped);
                                    throw stopped;
                                }
                            });
                        } catch (RuntimeException | Error stopped) {
                            handoffFailed.set(true);
                            throw stopped;
                        }
                    });
                    requireNoDeliveryFailure(boundedFailure);
                    return null;
                }));
        LOG.info("Snapshot read finished for table {} ({} events read; awaiting target confirmation)",
                stream, eventsRead.sum());
    }

    private record PreparedSnapshot(Map<String, TapTable> discovered,
            Map<String, PdkRowSchema> declared, Optional<SourcePosition> seam) {
    }

    /**
     * What the source's own schema calls each column of the table this event came from, or empty where it
     * describes none.
     *
     * <p>This is the one thing a connector's way back from a converted value has to go on. Its own way in
     * turned a driver type into something portable; the way back is handed the portable value and this
     * name, and rebuilds the driver type from the pair. Empty is a real answer - a table nothing
     * discovered, a connector whose schema names no types - and it means the target writes the portable
     * value, which is what it would have been handed anyway.
     *
     * <p><b>Read off the tables once, not once per row.</b> It depends on the table alone, and both loops
     * that consult it run once per event: worked out inside them, a wide table's whole field map is walked
     * and copied for every row read, on the hottest path this adapter has.
     */
    private static Map<String, PdkRowSchema> declaredTypes(Map<String, TapTable> tables) {
        Map<String, PdkRowSchema> schemas = new LinkedHashMap<>();
        tables.forEach((id, table) -> schemas.put(id, PdkRowSchema.of(table)));
        return schemas;
    }

    private static PdkRowSchema declaredTypes(Map<String, PdkRowSchema> tables, TapEvent event) {
        String tableId = event instanceof TapBaseEvent based ? based.getTableId() : null;
        return tables.getOrDefault(tableId, PdkRowSchema.EMPTY);
    }

    /** Indexes discovered tables by id, keeping discovery order. */
    private static Map<String, TapTable> byId(List<TapTable> tables) {
        Map<String, TapTable> byId = new LinkedHashMap<>();
        for (TapTable table : tables) {
            byId.put(table.getId(), table);
        }
        return byId;
    }

    /** Inits the connector and discovers the given streams (empty = all). */
    private List<TapTable> discover(PdkConnector connector, List<String> streams) throws Throwable {
        connector.connector().init(connector.context());
        return discoverTables(connector, streams);
    }

    /** Discovers the given streams without initializing — the caller has already inited the connector. */
    private List<TapTable> discoverTables(PdkConnector connector, List<String> streams) throws Throwable {
        List<TapTable> tables = new ArrayList<>();
        connector.connector().discoverSchema(connector.context(), streams, Integer.MAX_VALUE, tables::addAll);
        return tables;
    }

    /** One init, then discover the schema and read a small sample — the connection-test probe. */
    private Probe probe(PdkConnector connector, CaptureConfig config) throws Throwable {
        connector.connector().init(connector.context());
        List<TapTable> tables = new ArrayList<>();
        connector.connector().discoverSchema(connector.context(), config.streams(), Integer.MAX_VALUE, tables::addAll);

        List<TapEvent> sample = new ArrayList<>();
        BatchReadFunction batch = connector.functions().getBatchReadFunction();
        if (batch != null) {
            List<String> streams = config.streams().isEmpty() ? names(tables) : config.streams();
            for (String stream : streams) {
                if (sample.size() >= SAMPLE_SIZE) {
                    break;
                }
                // The discovered table, not a bare name. A connector builds its read from the table's
                // own columns, so a descriptor carrying none reads nothing - and one whose column map
                // was never created answers a connector asking for it by throwing, inside the connector,
                // where it reads as a broken connection rather than as a descriptor we failed to pass.
                // Discovery ran above and the table is already in hand.
                TapTable descriptor = discovered(tables, stream);
                // And fill its field types, as the snapshot read does. Discovery reports the database's
                // own type name and leaves the PDK type unset, so a descriptor that skips this step
                // carries its columns with every type null - the same shape of failure one step later,
                // and thrown from inside the connector just the same.
                connector.fillFieldTypes(descriptor);
                batch.batchRead(connector.context(), descriptor, null, SAMPLE_SIZE, (events, offset) -> {
                    for (TapEvent event : events) {
                        if (sample.size() < SAMPLE_SIZE) {
                            sample.add(event);
                        }
                    }
                });
            }
        }
        return new Probe(tables, sample);
    }

    /** Initializes a stream connector and places its discovered, typed tables on its context. */
    private PdkSourceModels prepareStream(PdkConnector connector, CaptureConfig config) throws Throwable {
        operation(connector,SourceOperationObserver.Capability.INITIALIZE, () -> { connector.connector().init(connector.context()); return null; });
        List<TapTable> discovered = operation(connector,SourceOperationObserver.Capability.METADATA_READ, () -> discoverTables(connector, config.streams()));
        OracleLogMinerIdentifiers.validateDiscovered(config, discovered);
        Map<String, TapTable> tables = byId(discovered);
        tables.values().forEach(connector::fillFieldTypes);
        var frozen = PdkSourceModels.freeze(connector, tables);
        connector.context().setTableMap(tableMap(frozen.tables()));
        return frozen;
    }

    private void streamLoop(PdkConnector connector, CaptureConfig config, Object resumeAt,
            SourcePosition resumePosition, Long startAt,
            CaptureListener listener, StreamReadFunction stream, CompletableFuture<Void> preflight,
            Acknowledgements acknowledgements, CdcDelivery delivery, StreamRecovery recovery,
            InitialCdcBoundary boundary, CaptureStart start, ConnectorRef reference,
            CdcCapabilitiesObserver observer) {
        var interrupted = new AtomicReference<Throwable>();
        var captured = new AtomicReference<PdkConnector.CapturedReadFailure>();
        var verification = new ReplayVerification(listener, delivery);
        try {
            var frozen = connector.underLoader(
                    () -> prepareStreamForRead(connector, config, delivery, interrupted, captured));
            var tables = frozen.tables();
            if (!completeStreamPreflight(config, tables, delivery, preflight)) return;
            // The opener waits for preflight. Only then may the worker wait for host registration.
            // A failed preflight or an already draining host cancels the delivery and releases this wait.
            delivery.registered.join();
            if (delivery.closed) return;
            Object replay = verifiedReplay(connector, resumeAt, verification, interrupted, captured);
            if (!verification.canContinue()) return;
            Throwable downstreamFailure = connector.underLoader(() -> {
                if (delivery.closed) return null;
                // streamRead is handed only stream names, so the connector reads each changed table's
                // schema off the context's table map and its resume position off the offset argument -
                // neither is assembled by open(). Discover-and-fill the tables onto the context the way the
                // snapshot read does, and derive a current stream position, or the tail cannot decode a
                // change (null table map) or even position (a null offset drives a schema-only recovery
                // that has no stored offset to recover from).
                // Resuming uses the verified replay position and reports the original durable anchor.
                // Every other start asks the connector to name a position for the present or the given
                // instant, keeping a null offset out of schema-only recovery.
                Object startOffset;
                if (firstSharedEpoch && start instanceof CaptureStart.Present && listener instanceof CaptureStartedListener started) {
                    if (!delivery.reserveAnchor(hostShutdown)) return null;
                    Optional<SourcePosition> anchor;
                    try {
                        startOffset = startOffset(connector, startAt);
                        if (delivery.closed) return null;
                        anchor = position(connector, startOffset);
                    } catch (Throwable failure) {
                        delivery.abandonAnchor();
                        throw failure;
                    }
                    if (!delivery.accept(() -> anchor.ifPresent(started::onStart), hostShutdown)) return null;
                } else {
                    startOffset = replay != null ? replay : startOffset(connector, startAt);
                    if (delivery.closed) return null;
                    startupCallback(delivery, () -> notifyStreamStarted(connector, listener, resumePosition, startOffset));
                }
                Map<String, PdkRowSchema> declared = frozen.declared();
                var callbackFailure = new AtomicReference<Throwable>();
                StreamReadConsumer consumer = streamConsumer(connector, declared, listener,
                        acknowledgements, delivery, recovery, boundary, callbackFailure);
                Object readerOffset = readerOffset(connector, startOffset, resumeAt != null, true);
                if (!delivery.closed && observer != null) {
                    startupCallback(delivery, () -> observeReader(observer, connector, config, start, reference, readerOffset, tables));
                }
                if (!recovery.beginRead(delivery)) return null;
                return invokeStream(() -> {
                    stream.streamRead(connector.context(), config.streams(), readerOffset, BATCH_SIZE, consumer);
                    return null;
                }, recovery, callbackFailure, failure -> {
                    recordStreamFailureFact(connector, delivery, captured, failure);
                    recordStreamReadFailure(connector, config, tables, delivery, interrupted, failure);
                });
            });
            if (downstreamFailure != null) throw downstreamFailure;
        } catch (Throwable failure) {
            verification.reportFailure(connector, preflight, recovery, interrupted, captured.get(), failure);
        }
    }

    // The host can start draining between the anchor and the capability write. Admit them separately.
    private void startupCallback(CdcDelivery delivery, Runnable callback) {
        if (hostShutdown == null) callback.run();
        else delivery.accept(callback);
    }

    private void observeReader(CdcCapabilitiesObserver observer, PdkConnector connector, CaptureConfig config,
            CaptureStart start, ConnectorRef reference, Object readerOffset, Map<String, TapTable> tables) {
        if (observer != null) observer.beforeRead(fixedReaderProbe(connector, config, start, reference, readerOffset, tables));
    }

    private Object verifiedReplay(PdkConnector connector, Object resumeAt, ReplayVerification verification,
            AtomicReference<Throwable> interrupted,
            AtomicReference<PdkConnector.CapturedReadFailure> captured) throws Throwable {
        if (resumeAt == null || !MysqlTransactionResume.TYPE.equals(resumeAt.getClass().getName())) return resumeAt;
        return connector.underLoader(() -> {
            try {
                return replayWithRetry(connector, resumeAt, verification);
            } catch (TapstateException failure) {
                if (verification.expired()) throw failure;
                recordStreamFailureFact(connector, verification.delivery, captured, failure);
                if (failure.code() == ConnectorError.CAPTURE_FAILED
                        && !verification.delivery.closed && streamReopening.getAsBoolean()
                        && retryableStream(connector, failure.getCause())) {
                    interrupted.set(failure);
                }
                throw failure;
            }
        });
    }

    private Object replayWithRetry(PdkConnector connector, Object resumeAt, ReplayVerification verification) throws Throwable {
        RetryWindow.Operation<Object> verify = () -> verification.attempt(connector, resumeAt);
        // A running recovery episode owns its own retry budget. Initial preflight has no such owner yet.
        if (streamReopening.getAsBoolean()) return verify.attempt();
        return RetryWindow.execute(() -> readRetries.apply(RetrySettingsStore.STREAM_READ),
                failure -> !verification.expired() && failure instanceof TapstateException coded
                        && coded.code() == ConnectorError.CAPTURE_FAILED ? PdkReadRetry.prepare(connector, PDKMethod.SOURCE_STREAM_READ, coded.getCause())
                        : Optional.empty(),
                () -> {
                    if (verification.delivery.closed || verification.expired() || Thread.currentThread().isInterrupted()) {
                        throw new CancellationException("the capture was closed during checkpoint verification");
                    }
                    connector.requireActive();
                }, verify);
    }

    private enum ReplayAttemptState { FINISHED, EXPIRED }

    /** Bounds each log inspection independently of the source retry interval. */
    private final class ReplayVerification {
        private final CaptureListener listener;
        private final CdcDelivery delivery;
        private final AtomicReference<Object> state = new AtomicReference<>(ReplayAttemptState.FINISHED);

        private ReplayVerification(CaptureListener listener, CdcDelivery delivery) {
            this.listener = listener;
            this.delivery = delivery;
        }

        private boolean canContinue() {
            return !delivery.closed && !expired();
        }

        private void reportFailure(PdkConnector connector, CompletableFuture<Void> preflight, StreamRecovery recovery,
                AtomicReference<Throwable> interrupted, PdkConnector.CapturedReadFailure captured, Throwable failure) {
            if (delivery.refusedByHost(failure)) return;
            if (!expired() || failure instanceof VirtualMachineError) {
                reportStreamFailure(connector, listener, preflight, delivery, recovery, interrupted, captured, failure);
            }
        }

        private boolean expired() {
            return state.get() == ReplayAttemptState.EXPIRED;
        }

        private Object attempt(PdkConnector connector, Object resumeAt) throws Throwable {
            // Each timer can expire only the attempt that installed it.
            Object attempt = new Object();
            state.set(attempt);
            Thread worker = Thread.currentThread();
            long deadline = streamRecoveryScheduler.nanoTime() + preflightTimeout.toNanos();
            Runnable cancel = streamRecoveryScheduler.scheduleAt(deadline, () -> {
                if (state.compareAndSet(attempt, ReplayAttemptState.EXPIRED) && !delivery.closed) {
                    worker.interrupt();
                    reportTimeout(connector.connectorId());
                }
            });
            try {
                return MysqlTransactionResume.forReplay(connector.connectorId(), resumeAt,
                        PdkJsonProvider.parser(), sql -> PdkMysqlRetention.read(connector, sql));
            } finally {
                if (state.compareAndSet(attempt, ReplayAttemptState.FINISHED)) cancel.run();
            }
        }

        private void reportTimeout(String connectorId) {
            String detail = "MySQL checkpoint verification timed out";
            var failure = new TapstateException(ConnectorError.POSITION_UNREADABLE,
                    Map.of(CONNECTOR, connectorId, DETAIL, detail), null);
            var publicFailure = new FailureFact.PublicFailure(failure.code().code(),
                    Map.of(CONNECTOR, connectorId, DETAIL, detail));
            try {
                delivery.accept(() -> listener.onFailure(new FailureFact(failure, Map.of(), publicFailure)));
            } catch (CancellationException cancelled) {
                // A closed capture neither owns this timeout nor accepts a new callback.
            }
        }
    }

    private static Throwable invokeStream(PdkConnector.Action<Void> read, StreamRecovery recovery,
            AtomicReference<Throwable> callbackFailure, java.util.function.Consumer<Throwable> reportFailure)
            throws Throwable {
        try {
            read.run();
        } catch (Throwable failure) {
            // Stop observation before reporting or PDK retry classification can block.
            recovery.finishInvocation();
            Throwable deliveryFailure = callbackFailure.get();
            if (deliveryFailure != null) return deliveryFailure;
            reportFailure.accept(failure);
            throw failure;
        } finally {
            recovery.finishInvocation();
        }
        // A connector can return normally after its delivery worker throws.
        return callbackFailure.get();
    }

    private record CdcProbeInput(String offset, String connection, String node,
            String tableNodes, String tables) {}

    private java.util.function.Supplier<Map<String, Map<Op, CdcEventCapability>>> fixedReaderProbe(
            PdkConnector reader, CaptureConfig config, CaptureStart start, ConnectorRef reference,
            Object offset, Map<String, TapTable> tables) {
        if (reader.functions().getCdcEventCapabilitiesFunction() == null) return Map::of;
        CdcProbeInput input;
        try {
            String id = config.connectorId();
            input = new CdcProbeInput(offset == null ? null : ConnectorOffsetCodec.toToken(id, offset),
                    ConnectorOffsetCodec.toToken(id, reader.context().getConnectionConfig()),
                    ConnectorOffsetCodec.toToken(id, reader.context().getNodeConfig()),
                    ConnectorOffsetCodec.toToken(id, reader.context().getTableNodeConfig()),
                    ConnectorOffsetCodec.toToken(id, new LinkedHashMap<>(tables)));
        } catch (TapstateException unavailable) {
            return Map::of;
        }
        return () -> probeFixedReader(config, start, reference, input);
    }

    @SuppressWarnings("unchecked") // All copied values came from the same typed reader context.
    private Map<String, Map<Op, CdcEventCapability>> probeFixedReader(
            CaptureConfig config, CaptureStart start, ConnectorRef reference, CdcProbeInput input) {
        try (var connector = openConfigured(config, config.node(), config.sharedNotes(), reference)) {
            var callback = connector.functions().getCdcEventCapabilitiesFunction();
            if (callback == null) return Map.of();
            var context = connector.context();
            context.setStateMap(new PdkCdcCapabilityProbe.ReadOnlyNotes(context.getStateMap()));
            context.setGlobalStateMap(new PdkCdcCapabilityProbe.ReadOnlyNotes(context.getGlobalStateMap()));
            return connector.underLoader(() -> {
                var loader = connector.connector().getClass().getClassLoader();
                String id = config.connectorId();
                context.setConnectionConfig((io.tapdata.entity.utils.DataMap)
                        ConnectorOffsetCodec.fromToken(id, input.connection(), loader));
                context.setNodeConfig((io.tapdata.entity.utils.DataMap)
                        ConnectorOffsetCodec.fromToken(id, input.node(), loader));
                context.setTableNodeConfig((Map<String, io.tapdata.entity.utils.DataMap>)
                        ConnectorOffsetCodec.fromToken(id, input.tableNodes(), loader));
                var tables = (Map<String, TapTable>) ConnectorOffsetCodec.fromToken(id, input.tables(), loader);
                context.setTableMap(tableMap(tables));
                var offset = input.offset() == null ? null : ConnectorOffsetCodec.fromToken(id, input.offset(), loader);
                if (start instanceof CaptureStart.Resume && offset == null) return Map.of();
                var selected = config.streams().isEmpty() ? List.copyOf(tables.keySet()) : config.streams();
                var request = PdkCdcCapabilityProbe.request(selected, start, offset, cutoff(start), BATCH_SIZE);
                return PdkCdcCapabilityProbe.resolve(selected, callback.probe(context, request));
            });
        } catch (TapstateException | io.tapdata.exception.TapCodeException unavailable) {
            return Map.of();
        } catch (InterruptedException cancelled) {
            Thread.currentThread().interrupt();
            return Map.of();
        } catch (RuntimeException | Error failure) {
            throw failure;
        } catch (Throwable failure) {
            throw new TapstateException(ConnectorError.CAPTURE_FAILED,
                    Map.of(CONNECTOR, config.connectorId(), DETAIL, "the CDC capability probe failed"), null);
        }
    }

    private PdkSourceModels prepareStreamForRead(PdkConnector connector, CaptureConfig config,
            CdcDelivery delivery, AtomicReference<Throwable> interrupted,
            AtomicReference<PdkConnector.CapturedReadFailure> captured) throws Throwable {
        try {
            return prepareStream(connector, config);
        } catch (Throwable opening) {
            recordStreamFailureFact(connector, delivery, captured, opening);
            if (!delivery.closed && streamReopening.getAsBoolean() && retryableStream(connector, opening)) {
                interrupted.set(opening);
            }
            throw opening;
        }
    }

    private boolean completeStreamPreflight(CaptureConfig config, Map<String, TapTable> tables,
            CdcDelivery delivery, CompletableFuture<Void> preflight) {
        if (!prepareStreamHost(config, tables, delivery, preflight) || delivery.closed) return false;
        // The metadata deadline does not govern binlog verification or its retry interval.
        if (preflight != null) preflight.complete(null);
        return true;
    }

    private boolean prepareStreamHost(CaptureConfig config, Map<String, TapTable> tables,
            CdcDelivery delivery, CompletableFuture<Void> preflight) {
        if (delivery.closed) return false;
        if (streamPreparer == null) return true;
        try {
            var selected = new ArrayList<TapTable>();
            for (String name : config.streams().isEmpty() ? tables.keySet() : config.streams()) {
                TapTable actual = tables.get(name);
                if (actual == null) {
                    throw new TapstateException(ConnectorError.CAPTURE_FAILED,
                            Map.of(CONNECTOR, config.connectorId(), DETAIL, "a selected stream table was not discovered"),
                            null);
                }
                selected.add(actual);
            }
            var actual = new LinkedHashMap<String, SourceTable>();
            for (SourceTable model : PdkSchemaDiscoverer.enteredModel(config.connectorId(), selected).tables()) {
                actual.put(model.name(), model);
            }
            streamPreparer.prepare(Map.copyOf(actual));
            return true;
        } catch (RuntimeException | Error hostFailure) {
            preflight.completeExceptionally(hostFailure);
            return false;
        }
    }

    private static void notifyStreamStarted(PdkConnector connector, CaptureListener listener,
            SourcePosition resumePosition, Object startOffset) {
        if (listener instanceof CaptureStartedListener started) {
            if (resumePosition != null) started.onStart(resumePosition);
            else position(connector, startOffset).ifPresent(started::onStart);
        }
    }

    private StreamReadConsumer streamConsumer(PdkConnector connector, Map<String, PdkRowSchema> declared,
            CaptureListener listener, Acknowledgements acknowledgements, CdcDelivery delivery,
            StreamRecovery recovery, InitialCdcBoundary boundary, AtomicReference<Throwable> callbackFailure) {
        return StreamReadConsumer.create((events, offset) -> delivery.accept(() -> {
            // A waiting callback may have arrived before the previous delivery failed.
            requireNoDeliveryFailure(callbackFailure);

            try {
                requireCdcBatchSize(connector, events);
                events.stream().filter(event -> !(event instanceof ControlEvent)).filter(TapBaseEvent.class::isInstance)
                        .map(TapBaseEvent.class::cast).map(TapBaseEvent::getTableId)
                        .filter(Objects::nonNull).distinct()
                        .forEach(table -> reportOperation(connector, table, SourceOperationObserver.Capability.STREAM_READ, null));
                // Release only the durable position already offered by the runtime, on this connector
                // thread before a downstream handover can block. An empty heartbeat takes this path too.
                acknowledgements.applyIfDue();
                if (boundary != null && boundary.pending()) {
                    boundary.deliver(connector, declared, listener, events, offset);
                } else {
                    handOver(connector, declared, listener, events, offset);
                }
            } catch (RuntimeException | Error downstreamFailure) {
                callbackFailure.compareAndSet(null, downstreamFailure);
                recovery.finishInvocation();
                throw downstreamFailure;
            }
        })).stateListener((oldState, newState) -> {
            if (newState == StreamReadConsumer.STATE_STREAM_READ_STARTED) recovery.confirm();
            else if (newState == StreamReadConsumer.STATE_STREAM_READ_ENDED) recovery.finishInvocation();
        });
    }

    private static void requireNoDeliveryFailure(AtomicReference<Throwable> failure) {
        Throwable previous = failure.get();
        if (previous instanceof RuntimeException runtime) throw runtime;
        if (previous instanceof Error error) throw error;
    }

    private void recordStreamReadFailure(PdkConnector connector, CaptureConfig config, Map<String, TapTable> tables,
            CdcDelivery delivery, AtomicReference<Throwable> interrupted,
            Throwable failure) {
        if (delivery.closed || delivery.refusedByHost(failure)) return;
        for (String table : config.streams().isEmpty() ? tables.keySet() : config.streams()) {
            reportOperation(connector, table, SourceOperationObserver.Capability.STREAM_READ, failure);
        }
        if (retryableStream(connector, failure)) {
            interrupted.set(failure);
        }
    }

    private static void recordStreamFailureFact(PdkConnector connector, CdcDelivery delivery,
            AtomicReference<PdkConnector.CapturedReadFailure> captured, Throwable failure) {
        if (!delivery.closed && !(failure instanceof CancellationException)
                && !(failure instanceof InterruptedException) && !(failure instanceof VirtualMachineError)) {
            captured.set(connector.captureReadFailure(failure, captureFailure(connector, failure)));
        }
    }

    static TapstateException captureFailure(PdkConnector connector, Throwable failure) {
        return failure instanceof TapstateException coded
                ? coded
                : new TapstateException(ConnectorError.CAPTURE_FAILED,
                        Map.of(CONNECTOR, connector.connectorId(), DETAIL, detail(failure)), failure);
    }

    private static void reportStreamFailure(PdkConnector connector, CaptureListener listener,
            CompletableFuture<Void> preflight, CdcDelivery delivery, StreamRecovery recovery,
            AtomicReference<Throwable> interrupted, PdkConnector.CapturedReadFailure captured, Throwable failure) {
        if (delivery.closed && !(failure instanceof VirtualMachineError)) {
            // A closed stream stopped because it was asked to, whatever it throws on the way down. The
            // interrupt the close sends breaks off whatever the batch is waiting in, and that answers in
            // its own words: a store write with its driver's exception, a source with one it wraps the
            // hand-over's failure in. Nothing reads a closed stream's failures, and publishing one fails
            // every pipeline on the capture -- a widening closes the stream it is replacing.
            return;
        }
        // The cdc stream runs on this daemon thread; its failure cannot be returned to the caller, so it
        // is delivered through the listener's error channel for the runtime to observe and drive the
        // pipeline into an error state. It is logged as well, so a dead stream is visible in the logs.
        //
        // Coded on the way out, the way the snapshot side of this port already codes what it catches.
        // This is the last place that knows what the failure was: nothing above understands a
        // connector's own exception types, and the code a user is finally shown is built by walking the
        // cause chain for something coded. Handed on uncoded, a connector that refused to start for a
        // reason it stated precisely arrives as "the job died", with the sentence naming what to
        // reconfigure surviving only in a log line.
        var fact = captured != null && captured.original() == failure
                ? connector.finishReadFailure(captured) : connector.failureFact(captureFailure(connector, failure));
        var reported = (TapstateException) fact.cause();
        boolean retry = interrupted.get() == failure;
        if (retry) recovery.interrupted(fact);
        if (preflight != null && preflight.completeExceptionally(reported) || retry) return;
        LOG.atWarn().addKeyValue("diagnostic", io.tapstate.core.logging.FailureLogSnapshot.of(fact))
                .log("cdc stream for connector {} stopped on a failure [{}]: {}", connector.connectorId(),
                        reported.code().code(), fact.publicFailure().params());
        listener.onFailure(fact);
    }

    private static Runnable scheduleStreamRecovery(long cutoffNanos, Runnable confirm) {
        var timer = Thread.ofVirtual().name("tapstate-cdc-recovery-confirm").start(() -> {
            long remaining = cutoffNanos - System.nanoTime();
            if (remaining > 0) {
                try { TimeUnit.NANOSECONDS.sleep(remaining); }
                catch (InterruptedException cancelled) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            confirm.run();
        });
        return () -> {
            if (timer != Thread.currentThread()) timer.interrupt();
        };
    }

    /** Serializes recovery signals and owns the no-callback observation timer for one invocation. */
    private final class StreamRecovery {
        private boolean beginRead(CdcDelivery delivery) {
            return !delivery.closed && beginInvocation();
        }

        private boolean closed;
        private boolean invocationActive;
        private boolean reportingRecovery;
        private Runnable cancelConfirmation;

        synchronized boolean beginInvocation() {
            if (closed) return false;
            invocationActive = true;
            reportingRecovery = streamReopening.getAsBoolean();
            if (reportingRecovery) {
                long cutoff = streamRecoveryScheduler.nanoTime() + STREAM_RECOVERY_CONFIRMATION_DELAY.toNanos();
                cancelConfirmation = streamRecoveryScheduler.scheduleAt(cutoff, this::confirm);
            }
            return true;
        }

        synchronized void interrupted(FailureFact failure) {
            if (closed) return;
            finishInvocation();
            streamInterrupted.accept(failure);
        }

        synchronized void finishInvocation() {
            invocationActive = false;
            reportingRecovery = false;
            cancelTimer();
        }

        synchronized void close() {
            closed = true;
            finishInvocation();
        }

        synchronized void confirm() {
            if (closed || !invocationActive || !reportingRecovery) return;
            reportingRecovery = false;
            cancelTimer();
            streamRecovered.run();
        }

        private void cancelTimer() {
            var cancel = cancelConfirmation;
            cancelConfirmation = null;
            if (cancel != null) cancel.run();
        }
    }

    private boolean retryableStream(PdkConnector connector, Throwable failure) {
        return streamInterrupted != null && readRetries.apply(RetrySettingsStore.STREAM_READ).enabled()
                && PdkReadRetry.prepare(connector, PDKMethod.SOURCE_STREAM_READ, failure).isPresent();
    }

    private static Object resumeOffset(PdkConnector connector, SourcePosition position) {
        return position == null ? null : ConnectorOffsetCodec.fromToken(connector.connectorId(), position.token(),
                connector.connector().getClass().getClassLoader());
    }

    private static Instant cutoff(CaptureStart start) {
        return switch (start) {
            case CaptureStart.At at -> at.instant();
            case CaptureStart.Resume resume -> resume.pendingStartAt();
            default -> null;
        };
    }

    private static Object readerOffset(PdkConnector connector, Object startOffset, boolean resumed, boolean allocateIdentity) {
        Object reader = MysqlResumeOffset.forReader(connector.connectorId(), startOffset,
                connector.context().getStateMap(), PdkJsonProvider::parser, allocateIdentity);
        return resumed ? PostgresResumeOffset.forReader(connector.connectorId(), reader,
                PdkJsonProvider::parser) : reader;
    }

    /**
     * Hands one delivery to {@code listener}: its changes, decoded, with the offset the source named for it.
     *
     * <p>A change stream also carries control events (heartbeats and the like) that signal the tail is alive but
     * carry no row; they are not decodable changes, so they are skipped. The batch goes over whole, with the one
     * offset the source named for it. The offset means the source had read to here once this entire batch was
     * handed over, so it belongs to the batch and not to any change inside it; and the batch itself is worth
     * keeping, because everything downstream that costs per act rather than per change -- writing the changes
     * down above all -- costs one act per batch only while the batch still exists.
     */
    private static void handOver(PdkConnector connector, Map<String, PdkRowSchema> declared,
            CaptureListener listener, List<TapEvent> events, Object offset) {
        List<Envelope> decoded = new ArrayList<>(Math.min(events.size(), BATCH_SIZE));
        for (TapEvent event : events) {
            if (!(event instanceof ControlEvent)) {
                var schema = declaredTypes(declared, event);
                var change = TapEventCodec.decodeChange(event, connector.conversions(), schema);
                // A source column carrying the reserved field name enters under its new name here, where a
                // change becomes a row, so nothing after this point ever sees the reserved name on a customer
                // column. The update evidence is read off the connector's own event first and renamed with it.
                decoded.add(ReservedColumn.entered(connector.connectorId(),
                        connector.sharedMongoUpdateEvidence() ? MongoUpdateEvidence.attach(event, change)
                                : SharedUpdateEvidence.attach(connector.sharedArtifact(), event, change, schema)));
            }
        }
        listener.onBatch(decoded, position(connector, offset));
    }

    /** One subscription's search for the first deliverable change at its initial timestamp cutoff. */
    private static final class InitialCdcBoundary {
        private volatile Instant cutoff;

        private InitialCdcBoundary(Instant cutoff) {
            this.cutoff = cutoff;
        }

        private boolean pending() {
            return cutoff != null;
        }

        private synchronized void deliver(PdkConnector connector, Map<String, PdkRowSchema> declared,
                CaptureListener listener, List<TapEvent> events, Object offset) {
            if (!pending()) {
                handOver(connector, declared, listener, events, offset);
                return;
            }
            boolean hasChanges = false;
            for (int i = 0; i < events.size(); i++) {
                TapEvent change = events.get(i);
                if (change instanceof ControlEvent) {
                    continue;
                }
                hasChanges = true;
                if (!(change instanceof TapBaseEvent event)) {
                    throw new IllegalArgumentException("unmapped change event type: " + change.getClass().getName());
                }
                Long time = TapEventCodec.sourceTime(event);
                if (time == null) {
                    throw new TapstateException(ConnectorError.PROJECTION_FAILED, Map.of(
                            CONNECTOR, connector.connectorId(),
                            DETAIL, "The CDC change has neither referenceTime nor time for start_from " + cutoff),
                            null);
                }
                if (!Instant.ofEpochMilli(time).isBefore(cutoff)) {
                    handOver(connector, declared, listener, events.subList(i, events.size()), offset);
                    cutoff = null;
                    return;
                }
            }
            // A positioned heartbeat covers no rows and leaves the cutoff pending.
            if (!hasChanges && offset != null) {
                handOver(connector, declared, listener, events, offset);
            }
        }
    }

    /**
     * What one cdc subscription has been told its source may release, and when that was last handed to the
     * connector.
     *
     * <p><b>One slot, holding the latest.</b> A durable position covers every one before it, so a newer one
     * replaces one not yet handed over, and a queue would only replay positions already superseded.
     *
     * <p><b>Handed over on the connector's own delivery thread, and on no other.</b> A source releases its log
     * over the connection it reads it from -- Postgres confirms a position on the very replication stream it
     * is polling -- and that connection is not safe to drive from a second thread while the first reads it.
     * The thread that acknowledges is the runtime's, which must not wait on a source either. So
     * acknowledging only fills the slot, and the next delivery hands it over. A quiet source still delivers
     * heartbeats, so a stream with no changes to pass on does not stop releasing.
     *
     * <p><b>As the connector's own offset.</b> A connector recognizes only a position of its own making and
     * passes over anything else in silence, so the token is read back into the object it was made from,
     * exactly as a resume reads it.
     *
     * <p><b>Again every interval, even unchanged.</b> A connector gives no sign that it acted on a position,
     * and some drop one without a word -- handed over before the source has started streaming, say -- so the
     * latest is handed over again every interval rather than once. That is harmless: it names the same
     * place. An attempt is timed whether it went through or failed, so a source that refuses is asked once
     * an interval rather than on every delivery.
     *
     * <p><b>Never at the stream's expense.</b> A position that cannot be handed over is reported, coded, to
     * the listener and in a rate-limited warning, and the delivery goes on as if nothing had happened: a
     * source that has not released yet keeps some log a while longer, and failing the stream over that
     * would make an outage of a delay.
     */
    private static final class Acknowledgements {

        private final PdkConnector connector;
        private final CaptureListener listener;
        /** The connector's flush function, or null when it registered none: then nothing is ever handed over. */
        private final FlushOffsetFunction flush;
        private final long intervalNanos;
        private final LongSupplier clock;

        /** The latest position acknowledged: set by whoever acknowledges, read by the delivery. */
        private final AtomicReference<SourcePosition> latest = new AtomicReference<>();

        /** Set by close and read by the delivery, so a delivery the source makes on its way down does nothing. */
        private volatile boolean closed;

        // The delivery's own bookkeeping, guarded by this so that it holds even for a source that delivers
        // from more than one thread over its life.
        private boolean attempted;
        private long lastAttemptNanos;
        private boolean warned;
        private long lastWarningNanos;
        private long failuresSinceWarning;

        Acknowledgements(PdkConnector connector, CaptureListener listener, FlushOffsetFunction flush,
                long intervalNanos, LongSupplier clock) {
            this.connector = connector;
            this.listener = listener;
            this.flush = flush;
            this.intervalNanos = intervalNanos;
            this.clock = clock;
        }

        /** Makes {@code durable} the latest, for the next delivery to hand over; does nothing once closed. */
        void offer(SourcePosition durable) {
            Objects.requireNonNull(durable, "durable");
            if (!closed) {
                latest.set(durable);
            }
        }

        void close() {
            closed = true;
        }

        /**
         * Hands the latest position to the connector when one is due: the subscription is open, the connector
         * registered a flush function, a position has been acknowledged, and an interval has passed since the
         * last attempt. Called on the delivery thread, before the batch is passed on.
         */
        synchronized void applyIfDue() {
            if (flush == null || closed) {
                return;
            }
            SourcePosition position = latest.get();
            if (position == null) {
                return;
            }
            long now = clock.getAsLong();
            if (attempted && now - lastAttemptNanos < intervalNanos) {
                return;
            }
            attempted = true;
            lastAttemptNanos = now;
            try {
                // Through the connector's own seam, for its loader and its pipeline attribution. A delivery
                // on the stream's own thread already carries both; one from a thread the connector started
                // for itself may not, and whatever the connector logs while it releases is this pipeline's.
                connector.underLoader(() -> {
                    flush.flushOffset(connector.context(), ConnectorOffsetCodec.fromToken(
                            connector.connectorId(), position.token(),
                            connector.connector().getClass().getClassLoader()));
                    return null;
                });
            } catch (VirtualMachineError fatal) {
                // Not a position the source refused but a process in trouble, which this bridge lets crash
                // bare wherever it surfaces.
                throw fatal;
            } catch (Throwable failure) {
                if (failure instanceof InterruptedException) {
                    // The stream is being closed, and the interrupt that says so is the connector's to see.
                    Thread.currentThread().interrupt();
                }
                failed(failure, now);
                return;
            }
            listener.onAcknowledged(position);
        }

        private void failed(Throwable failure, long now) {
            TapstateException coded = new TapstateException(ConnectorError.ACKNOWLEDGE_FAILED,
                    Map.of(CONNECTOR, connector.connectorId(), DETAIL, detail(failure)), failure);
            failuresSinceWarning++;
            if (!warned || now - lastWarningNanos >= ACKNOWLEDGE_WARNING_INTERVAL_NANOS) {
                var fact = connector.failureFact(coded);
                LOG.atWarn().addKeyValue("diagnostic", io.tapstate.core.logging.FailureLogSnapshot.of(fact))
                        .log("cdc stream for connector {} could not tell its source how far it may release its change "
                                + "log; the stream carries on and retries (failures since the last warning: {}) [{}]: {}",
                                connector.connectorId(), failuresSinceWarning, coded.code().code(), fact.publicFailure().params());
                warned = true;
                lastWarningNanos = now;
                failuresSinceWarning = 0;
            }
            listener.onAcknowledgeFailed(coded);
        }
    }

    /**
     * The discovered tables, in the shape a connector reads them off its context: by name, and by a walk
     * over every entry.
     *
     * <p>Handing over a lookup alone is not a smaller version of this - it is a map that throws. The
     * frozen contract implements the walk as a default that raises, so a connector which expands what it
     * was asked to watch, rather than asking for one name at a time, dies at the very start of its stream
     * with nothing decoded. A snapshot over the same source is unaffected, because it never walks; the
     * pair reads from outside as "this source cannot do change data capture at all", which is why a
     * witness admitting only snapshot rows cannot see it.
     *
     * <p>Both readings are views of the one map, so what the walk yields cannot drift from what the
     * lookup answers.
     */
    static KVReadOnlyMap<TapTable> tableMap(Map<String, TapTable> tables) {
        return new KVReadOnlyMap<>() {
            @Override
            public TapTable get(String name) {
                return tables.get(name);
            }

            @Override
            public Iterator<Entry<TapTable>> iterator() {
                java.util.Iterator<Map.Entry<String, TapTable>> entries = tables.entrySet().iterator();
                return new Iterator<>() {
                    @Override
                    public boolean hasNext() {
                        return entries.hasNext();
                    }

                    @Override
                    public Entry<TapTable> next() {
                        Map.Entry<String, TapTable> entry = entries.next();
                        return new TableEntry(entry.getKey(), entry.getValue());
                    }
                };
            }
        };
    }

    /** One entry of the table map, in the shape the walk yields. */
    private record TableEntry(String key, TapTable table) implements Entry<TapTable> {

        @Override
        public String getKey() {
            return key;
        }

        @Override
        public TapTable getValue() {
            return table;
        }
    }

    /**
     * The stream position the connector names for {@code atEpochMilli}, or for its present moment when
     * that is null — so the tail begins somewhere the source chose rather than driving a schema-only
     * recovery that has no stored offset. Null when the connector declares no offset function, which only
     * a present start reaches: an instant start is refused before this, where the caller can still hear it.
     */
    private static Object startOffset(PdkConnector connector, Long atEpochMilli) throws Throwable {
        TimestampToStreamOffsetFunction offset = connector.functions().getTimestampToStreamOffsetFunction();
        return offset == null ? null : offset.timestampToStreamOffset(connector.context(), atEpochMilli);
    }

    /**
     * The instant a start asks the source to resolve, as the epoch milliseconds the frozen contract takes,
     * or null when the start names no instant. The oldest change a source retains is asked for as the
     * beginning of the timeline: the contract has one way to ask about a point in time and no separate way
     * to ask for the earliest, so the two forms differ here only in which instant they name — while
     * staying distinct above, where "as far back as you go" and "back to 1970" are different asks and
     * fail differently.
     */
    private static Long startAt(CaptureStart start) {
        return switch (start) {
            case CaptureStart.At at -> at.instant().toEpochMilli();
            case CaptureStart.Earliest ignored -> 0L;
            case CaptureStart.Resume ignored -> null;
            case CaptureStart.Present ignored -> null;
        };
    }

    /**
     * A connector's own offset rendered as the position it stands for, or empty when the connector named
     * none. Empty is a statement, not a gap: this source did not say where it had read to, so a caller
     * needing a position has to refuse rather than invent one that no connector could be started from.
     */
    private static Optional<SourcePosition> position(PdkConnector connector, Object offset) {
        if (offset == null) {
            return Optional.empty();
        }
        // A snapshot renders its seam after the read's loader scope has ended. The
        // connector's native JSON service must still resolve under that same loader.
        Object represented = read(connector, () -> SqlServerOffset.forStorage(
                connector.connectorId(), offset, PdkJsonProvider::parser));
        return Optional.of(new SourcePosition(
                ConnectorOffsetCodec.toToken(connector.connectorId(), represented)));
    }

    /** Runs a read action under the connector loader, mapping a connector-side failure to a code. */
    private static <T> T read(PdkConnector connector, PdkConnector.Action<T> action) {
        try {
            return connector.underLoader(action);
        } catch (VirtualMachineError fatal) {
            throw fatal;
        } catch (Throwable failure) {
            throw captureFailure(connector, failure);
        }
    }

    /** Projects raw snapshot rows to envelopes; a codec refusal is a projection failure, not a read failure. */
    private static List<Envelope> decodeSnapshot(
            PdkConnector connector, List<TapEvent> raw, Map<String, TapTable> tables) {
        return decodeSnapshotRows(connector, raw, declaredTypes(tables));
    }

    /** The same, against the declared types already read off the tables -- once per read, not per batch. */
    private static List<Envelope> decodeSnapshotRows(
            PdkConnector connector, List<TapEvent> raw, Map<String, PdkRowSchema> declared) {
        List<Envelope> rows = new ArrayList<>(raw.size());
        try {
            for (TapEvent event : raw) {
                rows.add(TapEventCodec.decodeSnapshotRow(
                        event, connector.conversions(), declaredTypes(declared, event)));
            }
        } catch (RuntimeException e) {
            if (e instanceof TapstateException coded && (coded.code() == RowValueError.INTEGER_NOT_EXACT
                    || coded.code() == RowValueError.DECIMAL_NOT_EXACT)) throw coded;
            throw new TapstateException(ConnectorError.PROJECTION_FAILED,
                    Map.of(CONNECTOR, connector.connectorId(), DETAIL, detail(e)), e);
        }
        // Outside the conversion above, so a second collision keeps its own code and is not reported
        // as a row the connector could not project.
        rows.replaceAll(row -> ReservedColumn.entered(connector.connectorId(), row));
        return rows;
    }

    private static DiscoveredSchema toDiscoveredSchema(List<TapTable> tables) {
        List<TableSchema> mapped = new ArrayList<>(tables.size());
        for (TapTable table : tables) {
            List<FieldSchema> fields = new ArrayList<>();
            if (table.getNameFieldMap() != null) {
                table.getNameFieldMap().forEach((name, field) -> fields.add(new FieldSchema(name, field.getDataType())));
            }
            mapped.add(new TableSchema(table.getId(), fields));
        }
        return new DiscoveredSchema(mapped);
    }

    private static List<String> names(List<TapTable> tables) {
        List<String> names = new ArrayList<>(tables.size());
        for (TapTable table : tables) {
            names.add(table.getId());
        }
        return names;
    }

    private static <T> T requireFunction(T function) {
        if (function == null) {
            throw new IllegalStateException("connector does not provide the requested read capability");
        }
        return function;
    }

    /** Waits a bounded time for the stream thread to exit before its loader is closed. */
    private static void joinQuietly(Thread thread, long millis) {
        try {
            thread.join(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String detail(Throwable t) {
        return t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName();
    }

    /** The connection-test probe result: the discovered schema tables and a small raw sample. */
    /**
     * The discovered table for {@code stream}, or a descriptor declaring no columns when discovery did
     * not report it. Declaring no columns is a statement a connector can read; being unable to answer
     * what columns there are is not, which is why the fallback is never a raw descriptor.
     */
    private static TapTable discovered(List<TapTable> tables, String stream) {
        for (TapTable table : tables) {
            if (stream.equals(table.getId())) {
                return table;
            }
        }
        return TargetTapTable.bare(stream);
    }

    private record Probe(List<TapTable> tables, List<TapEvent> sample) {
    }
}
