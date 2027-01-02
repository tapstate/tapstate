package io.tapstate.runtime.srs;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.capture.*;
import io.tapstate.spi.store.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** Native physical tails and private snapshot attachments have independent lifetimes and authority. */
public final class NativeSrsCaptureRunUnit implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(NativeSrsCaptureRunUnit.class.getName());
    private final SrsStoreViews views;
    private final LongSupplier ticker;
    private final HazelcastInstance member;
    private final SourceAcknowledgements acknowledgements;
    private final ScheduledThreadPoolExecutor checkpoints = new ScheduledThreadPoolExecutor(1, task -> {
        Thread thread = new Thread(task, "tapstate-srs-checkpoints");
        thread.setDaemon(true);
        return thread;
    });
    private final CaptureObservation.Factory observations;
    private final java.util.function.Consumer<CaptureConfig> beforeReader;
    // Only the timer is shared. A slow database call must never occupy the timer thread.
    private final java.util.concurrent.ExecutorService checkpointWorkers = java.util.concurrent.Executors.newCachedThreadPool(
            Thread.ofPlatform().daemon().name("tapstate-srs-flush-", 0).factory());
    private final Set<Tail> tails = ConcurrentHashMap.newKeySet();
    private final Set<CaptureRun> snapshots = ConcurrentHashMap.newKeySet();
    private final Map<CaptureRun, PreparedSnapshot> preparedSnapshots = new ConcurrentHashMap<>();
    private final Set<CaptureRun> closingSnapshots = ConcurrentHashMap.newKeySet();
    private final Map<Runnable,CompletableFuture<Void>> closingOpenings = new ConcurrentHashMap<>();
    private final Map<Runnable,Runnable> pendingCloses = new ConcurrentHashMap<>();
    private final Map<CaptureRun,Runnable> runOwners = new ConcurrentHashMap<>();
    private final Map<RetentionKey, RetentionState> retentionStates = new ConcurrentHashMap<>();
    private final AtomicLong lastRetentionSweep;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Object shutdown = new Object();

    private record RetentionKey(CacheBusinessScope scope, String chainId) {}

    private static final class RetentionState {
        private WorkloadClaimFence capture;
        private String settledReclaimToken;
        private final LinkedHashSet<String> pending = new LinkedHashSet<>();
        private SrsRetentionPolicy scheduled;
        private long nextScan;
        private long lastUse;
        private boolean seenStopped;

        synchronized boolean inactive(long now) {
            return (scheduled == null || !scheduled.trimOnly()) && now - lastUse > TimeUnit.MINUTES.toNanos(5);
        }

        synchronized boolean missedStoppedScan() {
            boolean missing = scheduled != null && scheduled.trimOnly() && !seenStopped;
            seenStopped = false;
            return missing;
        }

        synchronized void resetIfFenceChanged(WorkloadClaimFence originalCapture, long now) {
            lastUse = now;
            if (!originalCapture.equals(capture)) {
                capture = originalCapture;
                settledReclaimToken = null;
            }
        }

        synchronized long delay(SrsRetentionPolicy policy, long now) {
            if (policy.trimOnly()) seenStopped = true;
            return changed(policy) || !pending.isEmpty() ? 0 : Math.max(0, nextScan - now);
        }

        private boolean changed(SrsRetentionPolicy policy) {
            // Each stopped pass has a new trim-only tenure and revision, even with unchanged days.
            return scheduled == null || scheduled.trimOnly() != policy.trimOnly()
                    || !scheduled.daysByTable().equals(policy.daysByTable())
                    || !policy.trimOnly() && scheduled.revision() != policy.revision();
        }

        synchronized int schedule(SrsRetentionPolicy policy, long now) {
            seenStopped = policy.trimOnly();
            if (changed(policy) || now - nextScan >= 0) {
                pending.retainAll(policy.daysByTable().keySet());
                pending.addAll(new TreeSet<>(policy.daysByTable().keySet()));
                scheduled = policy;
                nextScan = now + TimeUnit.MINUTES.toNanos(1);
            }
            return pending.size();
        }

        synchronized String nextTable(WorkloadClaimFence fence) {
            if (!fence.equals(capture) || pending.isEmpty()) return null;
            // Leave the table queued for retry if the transaction fails or its outcome is unknown.
            String table = pending.removeFirst();
            pending.addLast(table);
            return table;
        }

        synchronized void caughtUp(WorkloadClaimFence fence, String table) {
            if (fence.equals(capture)) pending.remove(table);
        }

        synchronized boolean isReclaimSettled(WorkloadClaimFence originalCapture, boolean trimmedAny, String token) {
            return !trimmedAny && token != null && originalCapture.equals(capture)
                    && token.equals(settledReclaimToken);
        }

        synchronized void clearReclaimSettlement(WorkloadClaimFence originalCapture) {
            if (originalCapture.equals(capture)) {
                settledReclaimToken = null;
            }
        }

        synchronized void recordReclaimResult(WorkloadClaimFence originalCapture, SrsModelStore.ReclaimResult result) {
            if (originalCapture.equals(capture)) {
                settledReclaimToken = result.deleted() == 0 && result.observedToken() != null
                        ? result.observedToken()
                        : null;
            }
        }
    }

    /** The same canonical log instance must also back the member's durable ring configuration. */
    public NativeSrsCaptureRunUnit(CacheBusinessScope scope,SrsStores stores,HazelcastInstance member) {
        this(scope, stores, member, CaptureObservation.NONE);
    }

    public NativeSrsCaptureRunUnit(CacheBusinessScope scope, SrsStores stores, HazelcastInstance member,
            CaptureObservation.Factory observations) {
        this(scope, stores, member, observations, null);
    }

    public NativeSrsCaptureRunUnit(CacheBusinessScope scope, SrsStores stores, HazelcastInstance member,
            CaptureObservation.Factory observations, java.util.function.Consumer<CaptureConfig> beforeReader) {
        this(scope, stores, member, observations, beforeReader, System::nanoTime);
    }

    NativeSrsCaptureRunUnit(CacheBusinessScope scope, SrsStores stores, HazelcastInstance member,
            CaptureObservation.Factory observations, java.util.function.Consumer<CaptureConfig> beforeReader,
            LongSupplier ticker) {
        this.ticker = ticker;
        this.lastRetentionSweep = new AtomicLong(ticker.getAsLong());
        this.observations = Objects.requireNonNull(observations, "observations");
        this.beforeReader = beforeReader;
        Objects.requireNonNull(scope,"scope"); Objects.requireNonNull(stores,"stores");
        this.member = Objects.requireNonNull(member,"member");
        this.views = (expected,guard) -> {
            guard.run();
            if (!scope.equals(expected)) throw new TapstateException(IoError.CACHE_BUSINESS_FENCED,Map.of(),null);
            return new SrsStores(stores.chains().guardedBy(guard),stores.models().guardedBy(guard),
                    stores.log(),stores.consumers().guardedBy(guard),stores.batchCheckpoints());
        };
        this.acknowledgements = new SourceAcknowledgements();
        checkpoints.setRemoveOnCancelPolicy(true);
    }

    /** A caller can retain the original failed tail until it leaves its own admission lock. */
    public interface RetainedTailOpening extends Runnable {
        boolean retainFailedTail(Throwable failure);
    }

    /** Only a physical CAPTURE owner opens this handle; no Pipeline consumer owns or closes it. */
    public Tail startTail(CacheBusinessScope scope,SrsChainState opened,WorkloadClaimFence originalCapture,
            CaptureConfig config,CaptureStart start,Function<SrsCaptureWriter,CapturePort> ports,Runnable requireActive) {
        return startTail(scope, opened, originalCapture, config, start, ports, requireActive, false);
    }
    public Tail startTail(CacheBusinessScope scope,SrsChainState opened,WorkloadClaimFence originalCapture,
            CaptureConfig config,CaptureStart start,Function<SrsCaptureWriter,CapturePort> ports,Runnable requireActive, boolean priorCacheHistory) {
        return startTail(scope, opened, originalCapture, config, start, ports, requireActive, priorCacheHistory, false);
    }

    public Tail startTail(CacheBusinessScope scope, SrsChainState opened, WorkloadClaimFence originalCapture,
            CaptureConfig config, CaptureStart start, Function<SrsCaptureWriter, CapturePort> ports,
            Runnable requireActive, boolean priorCacheHistory, boolean skipEmptyStartupAck) {
        return startTail(scope, new TailEpoch(opened, start, null), originalCapture, config, ports, requireActive,
                priorCacheHistory, skipEmptyStartupAck);
    }

    /** Publishes an original chain's serving epoch from its stream metadata callback. */
    public Tail startFirstTail(CacheBusinessScope scope, FirstEpoch first, WorkloadClaimFence originalCapture,
            CaptureConfig config, Function<SrsCaptureWriter, CapturePort> ports, Runnable requireActive,
            boolean skipEmptyStartupAck) {
        return startTail(scope, new TailEpoch(first.unopened(), CaptureStart.present(), first.publish()), originalCapture,
                config, ports, requireActive, false, skipEmptyStartupAck);
    }

    public record FirstEpoch(SrsChainState unopened, Supplier<SrsChainState> publish) { }

    private record TailEpoch(SrsChainState state, CaptureStart start, Supplier<SrsChainState> publish) { }

    @SuppressWarnings("java:S2095") // The original owner keeps the registered tail through any pending close.
    private Tail startTail(CacheBusinessScope scope, TailEpoch epoch, WorkloadClaimFence originalCapture,
            CaptureConfig config, Function<SrsCaptureWriter, CapturePort> ports, Runnable requireActive,
            boolean priorCacheHistory, boolean skipEmptyStartupAck) {
        Tail provisional = null;
        try {
            synchronized (this) {
                Runnable fixed = guard(requireActive); fixed.run();
                var stores = views.srs(scope, fixed);
                var state = epoch.state();
                var writer = epoch.publish() == null
                        ? new SrsCaptureWriter(scope, state, originalCapture, stores, member, fixed, priorCacheHistory, true)
                        : new SrsCaptureWriter(scope, state, originalCapture, stores, member, fixed, false, true,
                                Set.copyOf(config.streams()), epoch.publish());
                var health = new CaptureHealth();
                var owned = new Tail(writer, null, health, requireActive);
                provisional = owned;
                // A stop can find the provisional tail before its source and task are installed.
                owned.operations.lock();
                try {
                    tails.add(owned);
                    var port = Objects.requireNonNull(ports.apply(writer), "prepared capture port");
                    if (port instanceof AutoCloseable opening) owned.opening = () -> closeOpening(opening, state.captureId());
                    long servingEpoch = epoch.publish() == null ? state.epoch() : 1;
                    var source = observe(config, state.captureId(), state.miningChainId(), servingEpoch, originalCapture,
                            observation -> writer.start(port, config, epoch.start(), health, observation,
                                    beforeReader == null ? null : () -> beforeReader.accept(config)));
                    owned.subscription = source;
                    fixed.run();
                    owned.opening = null;
                    var opened = epoch.publish() == null ? state : writer.opened();
                    boolean awaitingCheckpoint = opened.checkpoint() == null || opened.checkpoint().position().order().epoch() != opened.epoch();
                    owned.subscription = owned.sourceAcks.follow(stores.chains().guardedBy(fixed), opened.miningChainId(),
                            opened.epoch(), source, health, fixed,
                            awaitingCheckpoint && (skipEmptyStartupAck || opened.pendingFreshFull() != null) ? opened : null);
                    fixed.run();
                    owned.checkpointTask = checkpoints.scheduleWithFixedDelay(owned::scheduleFlush, 10, 10, TimeUnit.SECONDS);
                    if (stores.batchCheckpoints().available()) {
                        owned.maintenanceTask = checkpoints.scheduleWithFixedDelay(owned::scheduleMaintenance, 1, 1, TimeUnit.SECONDS);
                    }
                    return owned;
                } finally { owned.operations.unlock(); }
            }
        } catch (RuntimeException | Error failure) {
            if (provisional != null) {
                provisional.writer.close();
                if (!(requireActive instanceof RetainedTailOpening retained) || !retained.retainFailedTail(failure))
                    closeAfter(failure, provisional::close);
            }
            throw failure;
        }
    }

    private Subscription observe(CaptureConfig config, String captureId, String chainId, long epoch,
            WorkloadClaimFence fence, Function<CaptureObservation, Subscription> open) {
        if (observations == CaptureObservation.NONE || config.node() == null) return open.apply(CaptureObservation.none());
        var node = config.node();
        // A shared physical tail has no single schema revision. Each admitted binding owns its models.
        var context = new CaptureObservation.Context(captureId, UUID.randomUUID().toString(), chainId,
                node.nodeId(), node.pipelineId(), SrsConsumerId.of(node.pipelineId(), node.nodeId()).value(),
                epoch, 0, fence, config.streams());
        var observation = CaptureObservation.create(observations, context);
        try { return open.apply(observation); }
        catch (RuntimeException | Error failure) {
            closeAfter(failure, () -> observation.retire(failure));
            throw failure;
        }
    }

    /** Consumption progress cannot shorten the source-time replay window. */
    public void retain(CacheBusinessScope scope,String chainId,WorkloadClaimFence originalCapture,Runnable requireActive) {
        retain(scope, chainId, originalCapture, requireActive, null);
    }

    /** Uses a planning snapshot from the same maintenance pass. Each expiry page rechecks the policy. */
    public void retain(CacheBusinessScope scope, String chainId, WorkloadClaimFence originalCapture, Runnable requireActive,
            SrsConsumerStore.RetentionSnapshot planned) {
        Runnable fixed = guard(requireActive);
        fixed.run();
        var stores = views.srs(scope, fixed);
        var snapshot = planned == null ? stores.consumers().retentionSnapshot(chainId).orElse(null) : planned;
        // Legacy facets still validate membership before reclaiming models.
        if (snapshot == null && stores.consumers().retentionFloors(chainId, stores.chains()).isEmpty()) return;
        var state = retentionState(scope, chainId, originalCapture);
        var policy = snapshot == null ? null : snapshot.policy();
        boolean trimmed = policy != null && !policy.trimOnly()
                && retainExpired(stores, chainId, policy, originalCapture, fixed, state);
        fixed.run();
        reclaimModelsIfNeeded(stores, chainId, originalCapture, fixed, state, trimmed,
                snapshot == null ? null : snapshot.reclaimToken());
    }

    private RetentionState retentionState(CacheBusinessScope scope, String chainId, WorkloadClaimFence originalCapture) {
        long now = ticker.getAsLong();
        if (retentionStates.size() > 512) {
            long last = lastRetentionSweep.get();
            if (now - last >= TimeUnit.MINUTES.toNanos(1) && lastRetentionSweep.compareAndSet(last, now)) {
                retentionStates.values().removeIf(state -> state.inactive(now));
            }
        }
        var state = retentionStates.computeIfAbsent(new RetentionKey(scope, chainId), ignored -> new RetentionState());
        state.resetIfFenceChanged(originalCapture, now);
        return state;
    }

    /** Only a complete inventory can distinguish a removed stopped chain from a slow rotation. */
    public void completeStoppedScan() {
        retentionStates.values().removeIf(RetentionState::missedStoppedScan);
    }

    /** Scheduling hint only. The original claim and policy are always proved again by CACHE. */
    public long expiryDelayNanos(CacheBusinessScope scope, String chain, SrsRetentionPolicy policy) {
        var state = retentionStates.get(new RetentionKey(scope, chain));
        return state == null ? 0 : state.delay(policy, ticker.getAsLong());
    }

    private static void reclaimModelsIfNeeded(SrsStores stores, String chainId, WorkloadClaimFence originalCapture,
            Runnable fixed, RetentionState state, boolean trimmedAny, String token) {
        if (state.isReclaimSettled(originalCapture, trimmedAny, token)) return;
        // Clear any prior settlement before reclaim runs so a failed reclaim retry cannot skip cleanup.
        state.clearReclaimSettlement(originalCapture);
        var result = stores.models().reclaimWithToken(chainId, originalCapture);
        fixed.run();
        state.recordReclaimResult(originalCapture, result);
    }

    private boolean retainExpired(SrsStores stores, String chain, SrsRetentionPolicy policy,
            WorkloadClaimFence fence, Runnable active, RetentionState state) {
        var now = Instant.now();
        long started = ticker.getAsLong();
        int remaining = state.schedule(policy, started);
        boolean trimmedAny = false;
        while (remaining-- > 0) {
            active.run();
            String table = state.nextTable(fence);
            if (table == null) break;
            SrsLogExpiry.Result result;
            try {
                String ring = SrsRingbuffer.ringName(chain, table);
                var log = stores.log();
                // The compatibility result reports progress only, never proof of completion.
                result = log instanceof SrsLogExpiry expiry
                        ? expiry.trimExpiredTurn(chain, ring, table, policy.revision(), now, fence)
                        : new SrsLogExpiry.Result(log.trimExpired(chain, ring, table, policy.revision(), now, fence), true);
            } catch (RuntimeException failure) {
                // An earlier page may already have committed.
                state.clearReclaimSettlement(fence);
                throw failure;
            }
            if (result.trimmed()) {
                state.clearReclaimSettlement(fence);
                trimmedAny = true;
            }
            if (!result.pending()) state.caughtUp(fence, table);
            if (ticker.getAsLong() - started >= TimeUnit.MILLISECONDS.toNanos(200)) break;
        }
        active.run();
        stores.batchCheckpoints().prune(chain, policy.revision(), now, fence);
        active.run();
        return trimmedAny;
    }

    public void retainStopped(CacheBusinessScope scope, String chain, SrsRetentionPolicy policy,
            WorkloadClaimFence fence, Runnable requireActive) {
        if (!policy.trimOnly()) throw new IllegalArgumentException("stopped log maintenance requires trim-only authority");
        var active = guard(requireActive);
        retainExpired(views.srs(scope, active), chain, policy, fence, active, retentionState(scope, chain, fence));
    }

    /** Resolves the existing durable read rule without publishing a cursor or treating read-ahead as confirmation. */
    public long initialReadAfter(CacheBusinessScope scope,String chain,String table,StartFrom start,String retention,Runnable requireActive) {
        Runnable fixed=guard(requireActive);fixed.run();var stores=views.srs(scope,fixed);String ring=SrsRingbuffer.ringName(chain,table);
        long next=SrsRingReader.from(new SrsRingbuffer(member.getRingbuffer(ring)),start,ignored -> {},retention,ring,stores.log()).nextReadSequence();
        fixed.run();return next-1;
    }

    /** Opens the first prepared read before returning, then drains only this consumer on a bounded worker. */
    public synchronized CaptureRun beginSnapshot(SrsConsumerRun run,CaptureConfig config,long firstSnapshotEpoch,
            Function<SrsSnapshotPreparation,CapturePort> ports,CaptureHandoff handoff,Runnable requireActive) {
        return beginSnapshot(run, config, firstSnapshotEpoch, ports, handoff, requireActive, null, java.time.Instant.EPOCH, ignored -> {});
    }
    /** Continues the exact post-tail consumer receipt; the original revision still governs pin publication. */
    public synchronized CaptureRun resumeSnapshot(SrsConsumerRun run,CaptureConfig config,long firstSnapshotEpoch,
            Function<SrsSnapshotPreparation,CapturePort> ports,CaptureHandoff handoff,Runnable requireActive,
            SrsConsumerProgress retained) {
        return beginSnapshot(run, config, firstSnapshotEpoch, ports, handoff, requireActive,
                null, java.time.Instant.EPOCH, ignored -> {}, Objects.requireNonNull(retained, "retained"));
    }

    public CaptureRun beginSnapshot(SrsConsumerRun run,CaptureConfig config,long firstSnapshotEpoch,
            Function<SrsSnapshotPreparation,CapturePort> ports,CaptureHandoff handoff,Runnable requireActive,
            SrsFreshFullPreparation freshFull, java.time.Instant preparedAt, java.util.function.Consumer<SrsFreshFullReceipt> beforeRows) {
        return beginSnapshot(run, config, firstSnapshotEpoch, ports, handoff, requireActive, freshFull, preparedAt, beforeRows, null);
    }

    // The returned run/background owns the load; failed startup closes it or retains the original cleanup owner.
    @SuppressWarnings("java:S2095")
    private CaptureRun beginSnapshot(SrsConsumerRun run,CaptureConfig config,long firstSnapshotEpoch,
            Function<SrsSnapshotPreparation,CapturePort> ports,CaptureHandoff handoff,Runnable requireActive,
            SrsFreshFullPreparation freshFull, java.time.Instant preparedAt, java.util.function.Consumer<SrsFreshFullReceipt> beforeRows,
            SrsConsumerProgress retained) {
        Runnable fixed = guard(requireActive);
        var rings = new TreeMap<String,String>();
        for (String table : config.streams()) rings.put(table,SrsRingbuffer.ringName(run.miningChainId(),table));
        SrsSnapshotPreparation preparation;
        synchronized (this) {
            fixed.run();
            preparation = new SrsSnapshotPreparation(views, run, rings, firstSnapshotEpoch, fixed, freshFull, preparedAt, retained);
        }
        SnapshotPhase.Load load = null;
        CaptureRun provisional = null;
        try {
            var health = new CaptureHealth();
            CaptureHandoff guarded = new CaptureHandoff() {
                @Override public void accept(io.tapstate.core.event.Envelope row) { fixed.run(); handoff.accept(row); }
                @Override public void loaded(String table) { fixed.run(); handoff.loaded(table); }
            };
            PreparedSnapshot opening;
            SrsFreshFullReceipt receipt;
            synchronized (this) {
                fixed.run();
                load = SnapshotPhase.openPrepared(Objects.requireNonNull(ports.apply(preparation), "prepared snapshot port"),
                        config, preparation, session -> retainSession(session, requireActive));
                // Capture the receipt before a stopper can close the registered preparation.
                receipt = freshFull == null ? null : preparation.freshFullReceipt();
                var background = new BackgroundLoad(load, guarded, Optional::empty, health, "tapstate-native-load-" + run.sourceId());
                provisional = new CaptureRun(Optional.of(new MiningChainId(run.miningChainId())), false, Optional.empty(), health, background);
                opening = new PreparedSnapshot(provisional, background);
                preparedSnapshots.put(provisional, opening);
                register(provisional, requireActive);
            }
            // Jet opens the replacement tail on another thread that needs this monitor.
            // Keep the load visible to shutdown, but deliver no rows until the tail is ready.
            if (freshFull != null) {
                fixed.run();
                opening.requirePending();
                Objects.requireNonNull(beforeRows, "beforeRows").accept(receipt);
            }
            synchronized (this) {
                fixed.run();
                opening.start();
                return provisional;
            }
        } catch (RuntimeException | Error failure) {
            preparation.close();
            if (provisional != null) {
                var abandoned = provisional;
                var prepared = load;
                closeAfter(failure, () -> abandonOpening(abandoned, prepared));
            }
            else if (load != null) closeAfter(failure,load::close);
            throw failure;
        }
    }

    /** A private change stream records batches before handoff and acknowledges only its original settled prefix. */
    public CaptureRun startDirect(CaptureConfig config,DirectChannelProgress opened,DirectChannelStore channels,
            CaptureStart start,CapturePort port,CaptureHandoff handoff,int capacity,Runnable requireActive) {
        return startDirect(config, opened, channels, start, port, handoff, capacity, requireActive, null);
    }

    // The returned subscription owns the writer; pendingCloses retains failed or incomplete cleanup.
    @SuppressWarnings("java:S2095")
    public synchronized CaptureRun startDirect(CaptureConfig config,DirectChannelProgress opened,DirectChannelStore channels,
            CaptureStart start,CapturePort port,CaptureHandoff handoff,int capacity,Runnable requireActive,
            RetainedDirectCaptures retained) {
        Objects.requireNonNull(opened,"opened");Objects.requireNonNull(channels,"channels");Objects.requireNonNull(handoff,"handoff");
        Runnable fixed=guard(requireActive);fixed.run();var window=Objects.requireNonNull(opened.current(),"opened capture");
        var writer=new DirectCaptureWriter(opened,window.captureFence(),window.pipelineFence(),channels,row -> {
            fixed.run();handoff.accept(row);fixed.run();
        },capacity,fixed,handoff::changesReady);
        Runnable ending=() -> {writer.close();writer.stopSources();closePortOpening(port,opened.context().captureId());};pendingCloses.put(ending,requireActive);
        var health=new CaptureHealth();Subscription source=null;CaptureRun provisional=null;
        try {
            source=observe(config, opened.context().captureId(), opened.context().channelId(), opened.epoch(), window.captureFence(),
                    observation -> writer.start(port,config,start,health,observation,retained));fixed.run();
            source=acknowledgements.follow(channels,opened,source,health,fixed,retained);
            provisional=new CaptureRun(Optional.empty(),false,0L,Optional.empty(),Optional.of(source),health);
            register(provisional,requireActive);fixed.run();pendingCloses.remove(ending);return provisional;
        } catch(RuntimeException|Error failure) {
            writer.close();
            if(provisional!=null) { var abandoned=provisional;closeAfter(failure,() -> stopSnapshot(abandoned)); }
            else if(source!=null)closeAfter(failure,source::close);
            closeAfter(failure,() -> closePending(ending));throw failure;
        }
    }

    /** Opens the original private seam before returning; its CDC tail follows the bounded load on the same worker. */
    // The background and returned run own the load; failure paths close or retain that same load.
    @SuppressWarnings("java:S2095")
    public synchronized CaptureRun beginDirectSnapshot(CaptureConfig config,DirectChannelProgress opened,DirectChannelStore channels,
            Function<DirectSnapshotPreparation,CapturePort> ports,CaptureHandoff handoff,int capacity,Runnable requireActive) {
        Runnable fixed=guard(requireActive);fixed.run();var preparation=new DirectSnapshotPreparation(opened,channels,fixed);
        SnapshotPhase.Load load=null;CaptureRun provisional=null;
        try {
            var port=Objects.requireNonNull(ports.apply(preparation),"prepared direct snapshot port");
            load=SnapshotPhase.openDirectPrepared(port,config,preparation,session -> retainSession(session,requireActive));fixed.run();var health=new CaptureHealth();
            CaptureHandoff guarded=new CaptureHandoff() {
                @Override public void accept(io.tapstate.core.event.Envelope row){fixed.run();handoff.accept(row);}
                @Override public void loaded(String table){fixed.run();handoff.loaded(table);}
            };
            var background=new BackgroundLoad(load,guarded,() -> {
                fixed.run();var current=channels.load(opened.context());fixed.run();
                var window=current.current();var original=opened.current();
                if(window==null || window.epoch()!=opened.epoch() || !window.captureFence().equals(original.captureFence())
                        || !window.pipelineFence().equals(original.pipelineFence()))throw new TapstateException(IoError.DIRECT_CHANNEL_UNAVAILABLE,Map.of("channel",opened.context().channelId()),null);
                var saved=current.resumeToken();if(saved==null || current.cursor().sinkAcked()==null)throw new TapstateException(IoError.DIRECT_CHANNEL_UNAVAILABLE,Map.of("channel",opened.context().channelId()),null);
                boolean snapshotBoundary = current.resumeOverride() == null && saved.equals(current.cursor().cdcStartPosition())
                        && current.cursor().sinkAcked().order().seq() == io.tapstate.core.event.SourceOrder.SNAPSHOT_SEQ;
                var sourceStart = new CaptureStart.Resume(new io.tapstate.spi.capture.SourcePosition(saved), null, snapshotBoundary);
                var writer=new DirectCaptureWriter(current,window.captureFence(),window.pipelineFence(),channels,row -> {
                    fixed.run();handoff.accept(row);fixed.run();
                },capacity,fixed,handoff::changesReady);
                Runnable ending=() -> {writer.close();writer.stopSources();closePortOpening(port,current.context().captureId());};pendingCloses.put(ending,requireActive);
                Subscription source=null;
                try {
                    source=observe(config, current.context().captureId(), current.context().channelId(), current.epoch(), window.captureFence(),
                            observation -> writer.start(port,config,sourceStart,health,observation));fixed.run();
                    var followed=acknowledgements.follow(channels,current,source,health,fixed);pendingCloses.remove(ending);return Optional.of(followed);
                } catch(RuntimeException|Error failure) {
                    writer.close();if(source!=null)closeAfter(failure,source::close);closeAfter(failure,() -> closePending(ending));throw failure;
                }
            },health,"tapstate-native-direct-load-"+opened.context().sourceId());
            var result=new CaptureRun(Optional.empty(),false,Optional.empty(),health,background);
            provisional=result;register(result,requireActive);fixed.run();background.start();return result;
        } catch(RuntimeException|Error failure) {
            preparation.close();
            if(provisional!=null){var abandoned=provisional;closeAfter(failure,() -> stopSnapshot(abandoned));}
            else if(load!=null)closeAfter(failure,load::close);
            throw failure;
        }
    }

    /** A bounded-only source opens no change chain or CDC seam and uses the already allocated row order. */
    // The returned run/background owns the load, including its deferred cleanup on failure.
    @SuppressWarnings("java:S2095")
    public synchronized CaptureRun beginSnapshotOnly(CaptureConfig config,long snapshotEpoch,CapturePort port,
            CaptureHandoff handoff,Runnable requireActive) {
        Objects.requireNonNull(config,"config"); Objects.requireNonNull(port,"port"); Objects.requireNonNull(handoff,"handoff");
        Runnable fixed=guard(requireActive); fixed.run(); SnapshotPhase.Load load=null; CaptureRun provisional=null;
        try {
            load=SnapshotPhase.openChainless(port,config,snapshotEpoch,batch -> retainBatch(batch,requireActive)); fixed.run(); var health=new CaptureHealth();
            CaptureHandoff guarded=new CaptureHandoff() {
                @Override public void accept(io.tapstate.core.event.Envelope row) { fixed.run(); handoff.accept(row); }
                @Override public void loaded(String table) { fixed.run(); handoff.loaded(table); }
            };
            var background=new BackgroundLoad(load,guarded,Optional::empty,health,"tapstate-native-bounded-"+config.connectorId());
            var result=new CaptureRun(Optional.empty(),false,Optional.empty(),health,background);
            provisional=result; register(result,requireActive); fixed.run(); background.start(); return result;
        } catch (RuntimeException|Error failure) {
            if (provisional!=null) { var abandoned=provisional; closeAfter(failure,() -> stopSnapshot(abandoned)); }
            else if (load!=null) closeAfter(failure,load::close);
            throw failure;
        }
    }

    public final class Tail implements AutoCloseable {
        private final SrsCaptureWriter writer;
        // Handle publication is separate from the subscription lifecycle guarded by this unit.
        @SuppressWarnings("java:S3077")
        private volatile Subscription subscription;
        // The unit synchronizes startup and retirement; this publishes only its cleanup handle.
        @SuppressWarnings("java:S3077")
        private volatile Runnable opening;
        private final CaptureHealth health;
        private ScheduledFuture<?> checkpointTask;
        private final SourceAcknowledgements sourceAcks = new SourceAcknowledgements();
        private final AtomicBoolean flushing = new AtomicBoolean();
        private final AtomicBoolean maintaining = new AtomicBoolean();
        private ScheduledFuture<?> maintenanceTask;
        private String maintenanceFailure;
        private volatile java.time.LocalDate lastDailyPrune;
        private final Runnable owner;
        private final AtomicBoolean ended = new AtomicBoolean();
        private final ReentrantLock operations = new ReentrantLock();
        private SrsFreshFullPreparation pendingReplacement;
        private Tail(SrsCaptureWriter writer,Subscription subscription,CaptureHealth health,Runnable owner) {
            this.writer = writer; this.subscription = subscription; this.health = health; this.owner = owner;
        }
        public CaptureHealth health() { return health; }

        SourceAcknowledgements.Followed acknowledgements() {
            // Only a fully opened tail is exposed to the coordinator.
            return (SourceAcknowledgements.Followed) subscription;
        }

        public boolean differsFrom(Map<String, SourceTable> expected) {
            return writer.differsFrom(expected);
        }

        public boolean usesSampledModels() {
            return writer.usesSampledModels();
        }

        /** Pause source releases before sampling a new seam. Appends and checkpoints may continue. */
        public synchronized SrsFreshFullPreparation replaceOnPublication(SrsFreshFullPreparation replacement) {
            if (pendingReplacement != null) throw stillEnding(replacement.originalChain().captureId());
            acknowledgements().pause();
            pendingReplacement = new SrsFreshFullPreparation() {
                @Override public SrsChainState originalChain() { return replacement.originalChain(); }
                @Override public SrsFreshFullReceipt publish(long epoch, String position, Map<String, SourceTable> actual,
                        java.time.Instant at) {
                    synchronized (Tail.this) {
                        if (pendingReplacement != this) throw new TapstateException(IoError.SRS_FULL_PREPARATION_UNPROVEN,
                                Map.of("chain", originalChain().miningChainId()), null);
                        return writer.replace(replacement, epoch, position, actual, at);
                    }
                }
            };
            return pendingReplacement;
        }

        /** Join an in-flight commit or prevent a late callback. Only the original attempt may resume releases. */
        public synchronized boolean cancelReplacement(SrsFreshFullPreparation attempt) {
            if (pendingReplacement != attempt) return false;
            pendingReplacement = null;
            if (writer.superseded()) return true;
            acknowledgements().resume();
            return false;
        }

        public void finishCheckpointing() {
            operations.lock();
            try {
                if (!ended.get() && health.failure().isEmpty()) writer.finishCheckpointing();
                if (checkpointTask != null) checkpointTask.cancel(false);
            } finally { operations.unlock(); }
        }
        private void scheduleFlush() {
            if (flushing.compareAndSet(false, true)) {
                checkpointWorkers.execute(() -> {
                    try { flushScheduled(); }
                    finally { flushing.set(false); }
                });
            }
        }

        private void flushScheduled() {
            operations.lock();
            try {
                if (!ended.get() && health.failure().isEmpty()) writer.flushCheckpoint();
            } catch (RuntimeException | Error failure) {
                writer.close();
                health.fail(failure);
            } finally { operations.unlock(); }
        }
        private void scheduleMaintenance() {
            var day = java.time.LocalDate.now(java.time.ZoneOffset.UTC);
            if (day.equals(lastDailyPrune) || !maintaining.compareAndSet(false, true)) return;
            checkpointWorkers.execute(() -> {
                try {
                    if (ended.get()) return;
                    writer.pruneDailyCounts();
                    lastDailyPrune = day;
                    maintenanceFailure = null;
                } catch (RuntimeException failure) {
                    String code = failure instanceof TapstateException coded ? coded.code().code() : failure.getClass().getSimpleName();
                    if (!code.equals(maintenanceFailure)) LOG.log(System.Logger.Level.WARNING,
                            "Could not maintain shared log metadata [{0}]", code);
                    maintenanceFailure = code;
                } finally { maintaining.set(false); }
            });
        }
        @Override public void close() {
            operations.lock();
            try {
                if (ended.get()) return;
                if (checkpointTask != null) checkpointTask.cancel(false);
                if (maintenanceTask != null) maintenanceTask.cancel(false);
                sourceAcks.close();
                writer.close(); if(subscription!=null)subscription.close(); writer.stopSources();
                if(opening!=null)opening.run();
                ended.set(true); tails.remove(this);
            } finally { operations.unlock(); }
        }
    }
    private static void closeOpening(AutoCloseable opening,String captureId) {
        try { opening.close(); }
        catch(RuntimeException|Error failure){throw failure;}
        catch(Exception failure){throw new TapstateException(CaptureError.STILL_ENDING,Map.of("captureId",captureId),null);}
    }
    private static void closePortOpening(CapturePort port,String captureId) {
        if(port instanceof AutoCloseable opening)closeOpening(opening,captureId);
    }
    private void abandonOpening(CaptureRun run, SnapshotPhase.Load load) {
        try {
            stopSnapshot(run);
        } catch (SnapshotSession.PendingClose pending) {
            // No handle will be returned. A deferred session has its own retry owner,
            // but an unclosed batch still needs the run.
            if (!load.hasOpenBatch()) unregister(run);
            throw pending;
        }
    }

    // Each opening has a private monitor. The tail worker never needs it, and independent
    // captures remain free to stop while one connector is closing.
    private final class PreparedSnapshot {
        private final CaptureRun run;
        private final BackgroundLoad background;
        private final Object cleanup = new Object();
        private boolean cancelled;

        private PreparedSnapshot(CaptureRun run, BackgroundLoad background) {
            this.run = run;
            this.background = background;
        }

        private synchronized void requirePending() {
            if (cancelled || preparedSnapshots.get(run) != this)
                throw new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
        }

        private synchronized void start() {
            requirePending();
            background.start();
            preparedSnapshots.remove(run, this);
        }

        private boolean stopBeforeStart() {
            // Only competing stoppers wait for connector I/O. Startup can always observe cancellation.
            synchronized (cleanup) {
                synchronized (this) {
                    if (preparedSnapshots.get(run) != this) return false;
                    cancelled = true;
                }
                try {
                    run.close();
                    unregister(run);
                } finally {
                    preparedSnapshots.remove(run, this);
                }
                return true;
            }
        }
    }

    private void unregister(CaptureRun run) {
        snapshots.remove(run);
        runOwners.remove(run);
    }

    public void stopSnapshot(CaptureRun original) {
        Objects.requireNonNull(original, "original");
        var opening = preparedSnapshots.get(original);
        if (opening != null && opening.stopBeforeStart()) return;
        if (!snapshots.contains(original)) return;
        if (!closingSnapshots.add(original)) throw stillEnding(original.chainId().map(MiningChainId::value).orElse("snapshot"));
        try {
            if (snapshots.contains(original)) {
                original.close();
                unregister(original);
            }
        } finally { closingSnapshots.remove(original); }
    }
    private void register(CaptureRun original,Runnable owner) {runOwners.put(original,owner);snapshots.add(original);}
    /** Retries only this opening's retained handles, even when business authorization has ended. */
    public void stopOpenings(Runnable originalOwner) {
        Objects.requireNonNull(originalOwner);Throwable first=null;
        for(var run:List.copyOf(snapshots))if(runOwners.get(run)==originalOwner)first=closeAfter(first,() -> stopSnapshot(run));
        for(var tail:List.copyOf(tails))if(tail.owner==originalOwner)first=closeAfter(first,tail::close);
        for(var pending:List.copyOf(pendingCloses.keySet()))if(pendingCloses.get(pending)==originalOwner)first=closeAfter(first,() -> closePending(pending));
        if(first instanceof RuntimeException runtime)throw runtime;if(first instanceof Error error)throw error;
    }
    private SnapshotSession retainSession(SnapshotSession original,Runnable owner) {
        Runnable close=original::close;pendingCloses.put(close,owner);
        return new SnapshotSession() {
            @Override public io.tapstate.core.common.FailureFact failureFact(Throwable failure){return original.failureFact(failure);}
            @Override public CaptureBatch read(String table){return original.read(table);}
            @Override public void close(){closePending(close);}
        };
    }
    private CaptureBatch retainBatch(CaptureBatch original,Runnable owner) {
        Runnable close=original::close;pendingCloses.put(close,owner);
        return new CaptureBatch() {
            @Override public io.tapstate.core.common.FailureFact failureFact(Throwable failure){return original.failureFact(failure);}
            @Override public boolean hasNext(){return original.hasNext();}
            @Override public io.tapstate.core.event.Envelope next(){return original.next();}
            @Override public Optional<SourcePosition> seam(){return original.seam();}
            @Override public void close(){closePending(close);}
        };
    }
    private void closePending(Runnable original) {
        if (!pendingCloses.containsKey(original)) return;
        var attempt = new CompletableFuture<Void>();
        var inFlight = closingOpenings.putIfAbsent(original, attempt);
        if (inFlight != null) throw new SnapshotSession.PendingClose(CaptureError.STILL_ENDING,
                Map.of("captureId", "source opening"), null, inFlight);
        try {
            if (pendingCloses.containsKey(original)) {
                original.run();
                pendingCloses.remove(original);
            }
        } catch (SnapshotSession.PendingClose pending) {
            pending.completion().whenComplete((ignored, failure) -> completeClose(original, attempt, failure));
            throw pending;
        } catch (RuntimeException | Error failure) {
            completeClose(original, attempt, failure);
            throw failure;
        }
        completeClose(original, attempt, null);
    }
    private void completeClose(Runnable original, CompletableFuture<Void> attempt, Throwable failure) {
        closingOpenings.remove(original, attempt);
        if (failure == null) attempt.complete(null);
        else attempt.completeExceptionally(failure);
    }
    private static TapstateException stillEnding(String captureId) {
        return new TapstateException(CaptureError.STILL_ENDING, Map.of("captureId", captureId), null);
    }
    private Runnable guard(Runnable original) {
        Objects.requireNonNull(original,"requireActive");
        return () -> {
            if (closed.get()) throw new TapstateException(IoError.CACHE_BUSINESS_FENCED,Map.of(),null);
            original.run();
            if (closed.get()) throw new TapstateException(IoError.CACHE_BUSINESS_FENCED,Map.of(),null);
        };
    }
    private static Throwable closeAfter(Throwable primary,Runnable close) {
        try { close.run(); }
        catch (RuntimeException | Error failure) {
            if (primary == null) return failure;
            if (failure != primary) primary.addSuppressed(failure);
        }
        return primary;
    }
    @Override public void close() {
        synchronized (this) {
            closed.set(true);
            retentionStates.clear();
        }
        // Drain outside the admission monitor even when another caller is already stopping a load.
        synchronized (shutdown) {
            closeResources();
        }
    }

    private void closeResources() {
        Throwable first = null;
        for (var run : List.copyOf(snapshots)) first = closeAfter(first,() -> stopSnapshot(run));
        for (var tail : List.copyOf(tails)) first = closeAfter(first,tail::close);
        for(var pending:List.copyOf(pendingCloses.keySet()))first=closeAfter(first,() -> closePending(pending));
        checkpoints.shutdownNow();
        checkpointWorkers.shutdownNow();
        first = closeAfter(first,acknowledgements::close);
        if (first instanceof RuntimeException runtime) throw runtime;
        if (first instanceof Error error) throw error;
    }
}
