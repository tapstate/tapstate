package io.tapstate.runtime.engine.nest;

import io.tapstate.runtime.engine.StageTimer;
import io.tapstate.runtime.engine.NodeFlowObservation;
import com.hazelcast.internal.metrics.DynamicMetricsProvider;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.jet.datamodel.Tuple2;
import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.Inbox;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.Watermark;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.PayloadBytes;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.lifecycle.Stage;
import io.tapstate.core.lifecycle.Staged;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.LevelBounds;
import io.tapstate.runtime.engine.ReplayFloor;
import io.tapstate.runtime.engine.SettledPositions;
import io.tapstate.spi.transform.TransformPort;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.HashSet;
import java.util.Set;
import java.util.function.Function;

/**
 * The vertex that holds whole documents: root rows arrive and become the document, elements arrive
 * already knowing where in it they belong, and what goes out is the document as it now stands.
 *
 * <p>Output is the state a document has reached, not the change that got it there - every emission is a
 * whole document, which is what makes it safe for a sink to apply out of order and for a restart to
 * repeat. One emission per document per drain rather than per event: a document touched by twenty
 * elements in one batch is rendered once, which is where most of the write amplification of assembling
 * documents goes.
 *
 * <p>While the root is absent there is no document to emit, whatever arrived - an element on its own
 * would render a skeleton with no root fields, and downstream that skeleton is a ghost document that
 * nothing later removes. A root that is deleted is the one thing that still goes out, because the sink
 * has a document to remove; it carries the key and nothing else, and is not an assembled document.
 */
public final class AssemblerProcessor extends AbstractProcessor implements Staged, DynamicMetricsProvider {
    private String logicalNode;
    private final java.util.concurrent.atomic.AtomicReference<NodeFlowObservation> observation =
            new java.util.concurrent.atomic.AtomicReference<>();

    AssemblerProcessor withLogicalNode(String node) {
        logicalNode = vertex.pathId().isEmpty() ? node : null;
        return this;
    }

    @Override
    public Stage stage() {
        return Stage.NEST;
    }

    /**
     * The shortest gap between two sweeps for changes that may stop being held.
     *
     * <p>A vertex with nothing arriving is asked to make progress over and over, and a sweep reads the
     * layer behind the map — what each document is still holding, and whether the stream its root would
     * come on has finished loading. Sweeping every turn would put those reads on the idle path, which is
     * the one place they must never be. What is being bounded here is measured in hours.
     */
    private static final long SWEEP_INTERVAL_MILLIS = 1_000L;
    private static final int TOMBSTONE_SWEEP_ROOTS = 128;

    private final NestVertex vertex;
    private final List<EmbedSlot> slots;
    private final boolean hasReferenceSlots;

    /**
     * Where the rows this tree's levels point at are read from, by the namespace the slot naming them
     * carries. Read only, and read by key only: this vertex never writes an entry of any of them, which is
     * what lets it reach outside its own partition for one at all.
     */
    private final Map<String, NestStore<Map<String, Object>>> referenced;
    private Map<String, NestBinding.ReplicaLookup> replicaLookups = Map.of();
    private NestBinding.ReplicaLookups replicaBatches = NestBinding.ReplicaLookups.NONE;
    private NestBinding.ReplicaSnapshotRows replicaSnapshotRows;
    private NestRelations relations;

    AssemblerProcessor withRelations(NestRelations relations) {
        this.relations = relations;
        return this;
    }

    private void loadRows(Collection<RootAssembly> roots) {
        if (!loadRowsWithinBudget(roots)) throw new TapstateException(
                io.tapstate.spi.store.IoError.DOCUMENT_TOO_LARGE, Map.of("id", vertex.mapName()), null);
    }

    private boolean loadRowsWithinBudget(Collection<RootAssembly> roots) {
        if (relations == null || roots.isEmpty()) return true;
        var batch = relations.new Batch();
        roots.forEach(root -> root.requestRows(batch));
        return batch.resolveWithinBudget();
    }

    private NestSnapshotBatch prepared;
    private NestInbound preparedEdge;
    private long preparedAt;
    private final Deque<PendingSnapshot> pendingSnapshots = new ArrayDeque<>();
    private record PendingSnapshot(Set<Object> keys, java.util.concurrent.CompletableFuture<Void> saved,
            Runnable publish) {}
    private Set<Integer> coveredSnapshotOrdinals = Set.of();
    private List<NestTopology.Branch> snapshotBranches = List.of();
    private final Map<Integer, List<String>> retainedChildKeys = new LinkedHashMap<>();
    private final Set<String> snapshotInputs;
    private final Map<String, Watermark> preparedBounds = new LinkedHashMap<>();
    private final String rootInput;
    private final Map<Integer, Watermark> coveredSnapshotBounds = new LinkedHashMap<>();
    private Watermark replicaRootSnapshotBound;
    private Watermark heldReplicaRootBound;
    private boolean replicaSnapshotGroupReady;
    private long releasedReplicaSnapshotEpoch;
    private final NestStore<RootAssembly> store;
    private final RootStateBatch rootBatch;
    private final boolean batchDeepSnapshots;

    private boolean snapshotRootsHaveHistory;
    private final String outputStream;
    private final Deque<Object> outgoing = new ArrayDeque<>();
    private final LevelBounds bounds;
    private final ReplayFloor floor;

    /**
     * How many elements any one document may hold. Read once: it is chosen where the job is built, not
     * here.
     */
    private final long elementLimit;

    /** How many changes one document here may hold for a root, or an ancestor, that has not arrived. */
    private final long pendingLimit;

    /** How many records of deleted elements one document here may keep once what may go has gone. */
    private final long tombstoneLimit;
    // Independent of the ordinary deletion budget. A record holds only one leaf address and its orders.
    static final int LEAF_DEPARTURE_LIMIT = 20_000;

    /** How many changes one entry of the parking area carries. Read once, where everything else is chosen. */
    private final long migrationBatch;

    /** How many changes one hand-over may leave in the parking area before the job is failed. */
    private final long parkingLimit;

    /** How long a hand-over may sit uncollected before it is given up on. */
    private final long migrationProtection;

    /**
     * Where rows that can never reach a document go. Reached only from the parking area here: everything else
     * this vertex holds is in a document or on its way into one.
     */
    private final NestDeadLetter deadLetter;
    private final boolean settleMissingReferencesOnComplete;
    private boolean settledMissingReferencesOnComplete;
    private Iterator<Object> referencesToSettleOnComplete;
    private boolean flushingCompletedReferenceBatch;
    private final ChainAxes snapshotAxes;
    private final Map<String, LookupSnapshot> lookupSnapshots;
    private final Map<Integer, Map<String, SourceOrder>> snapshotBounds = new LinkedHashMap<>();
    private final Set<String> completedObjectLookups = new LinkedHashSet<>();
    private Iterator<Object> snapshotWaiters;
    private boolean flushingSnapshotBatch;
    private boolean boundReleasePending;
    private final Map<Object, Map<String, ChainPosition>> waitingPositions = new LinkedHashMap<>();
    // Bounded key observations, never root values. Only this processor creates state under its keys,
    // and the first touch consumes a remembered absence. Eviction and restart read durable state again.
    private final LinkedHashMap<Object, ReferenceState> recentReferenceStates = new LinkedHashMap<>(64, 0.75f, true);
    private static final int MAX_RECENT_REFERENCE_STATES = 4_096;
    private static final int MAX_SNAPSHOT_LOOKAHEAD = 4_096;

    /**
     * Keys keeping a deletion or leaf departure, which is where the sweep that drops them has to look. Kept for
     * the same reason as {@link #holding}: the store cannot be asked which of its keys hold anything.
     *
     * <p>A restart starts it empty, and unlike {@link #holding} the keys do not all come back on their own —
     * a record whose deletion the frontier has already passed is not replayed, so nothing re-files it until
     * that key is touched again. What is left behind that way is bounded and idle: a key nothing touches
     * again is a key that has stopped growing, and one that is touched is filed here again on the spot.
     */
    private final LinkedHashSet<Object> keeping = new LinkedHashSet<>();

    /**
     * Keys held back because a row they point at has not been read yet. Kept so that the word saying such
     * a row is already filed can be dropped without reading anything: it is sent on every row of a
     * pointing stream, and on the ordinary path none of them is waiting.
     *
     * <p><b>Wrong in only one direction, and it is the harmless one.</b> A key left here after it stopped
     * waiting costs one drain that had nothing to do; a key missing from here while it waits is the lost
     * word this exists to deliver. So it is added wherever a wait is seen and removed only where the
     * document demonstrably went out or went away - never on a path that returned early for some other
     * reason, where what it is waiting for was not re-decided.
     *
     * <p>A restart starts it empty, and needs nothing else: a document waiting on a row it points at has
     * its own row held short of the durable frontier, so that row is replayed and the document is drawn
     * again from it, reading the row it wanted rather than being told about it.
     */
    private final Set<Object> waiting = new LinkedHashSet<>();

    /** Event times of documents held only for referenced rows that may be absent from a finite sample. */
    private final Map<Object, Long> waitingTimestamps = new LinkedHashMap<>();

    /** When the records of deletion were last swept, or null before the first sweep. */
    private Long forgottenAt;

    /**
     * When the deleted roots were last weighed for dropping, or null before the first pass. Its own
     * reading rather than the one beside it, so neither sweep can starve the other by running first and
     * moving a clock they share.
     */
    private Long weighedAt;

    /**
     * What the sweeps here measure their own interval against. It is only ever read to decide whether
     * enough time has passed to look again — nothing this vertex holds is ever given up because a clock
     * reached some time.
     */
    private final NestClock clock;

    /**
     * Roots whose deletion has gone downstream and whose record is still kept, against what that deletion
     * covered. They are remembered as they happen rather than looked for later, because a store is not
     * something this can walk: asking one for its keys is what read-through exists to avoid.
     */
    private final Map<Object, Map<String, ChainPosition>> deleted = new LinkedHashMap<>();

    /** How often a document may go out, and whether versions of it may be merged into one send. */
    private final NestSendPolicy sending;

    /**
     * Where subtrees sit while they move between documents, or null where this run has nowhere to hand one
     * through. Not the same store as the documents: what is here belongs to no key of this vertex until the
     * document gaining it takes it, and the sweeps here walk the keys of documents.
     */
    private final NestStore<ParkedSubtree> parking;

    /** A future root move can bring live rows whose original orders precede the leaf floors. */
    private final boolean receivesRootHandovers;

    /**
     * Where what killed this vertex is written down before Jet is told, so a nest's own code reaches the
     * read faces rather than the generic engine failure. Resolved on the member in {@code init}; a vertex
     * driven directly by a test never gets one and records nothing, which is what the default stands for.
     */
    private NestFailureRecording failures = NestFailureRecording.of(null);

    /**
     * The documents with a window open over them: when the window opened, and what a send folded into it is
     * keeping the frontier below. Only ever as many entries as there are roots changed within one window of
     * each other, and the sweep that ends them is what keeps it that way.
     *
     * <p>What is kept per entry is the position and not the state. Holding the assembly itself would spare a
     * read at the end of the window and put every recently changed document in the heap, outside the budget
     * that decides what stays in memory - a second, invisible copy of exactly what that budget is set to
     * bound.
     */
    private final Map<Object, Window> windows = new LinkedHashMap<>();

    // The highest position per chain that needs no further document here, waiting until this level holds
    // nothing lower on that chain. These come from rows no document names and from a first filing already
    // present in the document that crossed ahead of its wake. In memory, like the windows beside it: a
    // restart that has lost one has lost only a chance to advance a frontier, which is the direction to
    // lose in.
    private final Map<String, ChainPosition> settledAhead = new LinkedHashMap<>();

    /**
     * The moves whose subtree is parked and not yet collected, against what the change that started each was
     * covering. It is what keeps the durable frontier below a hand-over in flight: those rows are in no
     * document at all while they sit there, so a frontier allowed past would leave a restart resuming above
     * the move, with nothing to replay it and nothing to collect what was parked.
     *
     * <p>In memory, like the windows beside it, and for the same reason: a restart that has lost this has
     * also not acknowledged the change that made the entry, so the move is replayed and recorded again.
     */
    private final Map<ParkedSubtree.At, Held> handedOver = new LinkedHashMap<>();

    /**
     * One hand-over in flight: what the change that started it was covering, when it was parked, how many
     * pieces it was written in and how many changes it left there.
     *
     * <p>Here rather than in the entry itself, so that nothing about a hand-over's shape is written down and
     * read back by a later build. A restart loses this - and has by definition not acknowledged the change
     * that made the entry, since the frontier is held below it - so the move is replayed and recorded again.
     */
    private record Held(Map<String, ChainPosition> since, long parkedAt, int pieces, long changes) {
    }

    /**
     * Documents owed a subtree that had not been parked when the element arrived, by the key of the document
     * owed it. Bounded by the moves actually in flight, because only a change whose old key was told it had
     * gone is ever recorded here.
     */
    private final Map<ParkedSubtree.At, Owed> owed = new LinkedHashMap<>();
    private final Map<ParkedSubtree.At, RootMoveAcks.Ticket> awaitingRoot = new LinkedHashMap<>();
    private com.hazelcast.core.HazelcastInstance member;

    /**
     * A document owed a hand-over: which key it is, and the source's time for the change that made it owed.
     * The time travels because the document goes out again once the rows land, and a send with no time on it
     * would place a change downstream at the epoch rather than where the source put it.
     *
     * <p>{@code since} is the position of that change, and it is what keeps the frontier beneath it. Being
     * owed is held here and nowhere else: the rows are still in the document the other half has yet to
     * empty, so nothing durable is missing - what is missing is anything that would look again. Let the
     * frontier past and a restart resumes above the change, so the other half is never replayed and this
     * one never asks, leaving the document under neither key with every count reading healthy.
     */
    private record Owed(Object key, long ts, long awaitedSince, Map<String, ChainPosition> since,
            ParkedSubtree.Move move) {
    }

    /** An assembler in a job that propagates no frontier: it promises nothing and passes nothing on. */
    public AssemblerProcessor(NestVertex vertex, List<EmbedSlot> slots, NestStore<RootAssembly> store,
            String outputStream) {
        this(vertex, slots, store, outputStream, null, null, ReplayFloor.NONE);
    }

    /** An assembler that forgets deleted roots once {@code floor} says their deletion cannot come back. */
    public AssemblerProcessor(NestVertex vertex, List<EmbedSlot> slots, NestStore<RootAssembly> store,
            String outputStream, ReplayFloor floor) {
        this(vertex, slots, store, outputStream, null, null, floor);
    }

    /**
     * An assembler that also passes a frontier on. {@code chainsByOrdinal} says which chains each of its
     * edges is compiled to carry - all of them must have promised before it says anything about one - and
     * everything its documents are still holding tightens the answer further.
     */
    public AssemblerProcessor(NestVertex vertex, List<EmbedSlot> slots, NestStore<RootAssembly> store,
            String outputStream, ChainAxes axes, Map<Integer, List<String>> chainsByOrdinal) {
        this(vertex, slots, store, outputStream, axes, chainsByOrdinal, ReplayFloor.NONE);
    }

    /** An assembler held to what {@code settings} allows this nest to hold, and to nothing else. */
    public AssemblerProcessor(NestVertex vertex, List<EmbedSlot> slots, NestStore<RootAssembly> store,
            String outputStream, NestSettings settings) {
        this(vertex, slots, store, outputStream, null, null, ReplayFloor.NONE, settings);
    }

    /** The whole of it: a frontier passed on, and deleted roots forgotten once it is safe to. */
    public AssemblerProcessor(NestVertex vertex, List<EmbedSlot> slots, NestStore<RootAssembly> store,
            String outputStream, ChainAxes axes, Map<Integer, List<String>> chainsByOrdinal,
            ReplayFloor floor) {
        this(vertex, slots, store, outputStream, axes, chainsByOrdinal, floor, NestSettings.defaults());
    }

    /** The whole of it, held to what this nest is allowed to hold. */
    public AssemblerProcessor(NestVertex vertex, List<EmbedSlot> slots, NestStore<RootAssembly> store,
            String outputStream, ChainAxes axes, Map<Integer, List<String>> chainsByOrdinal,
            ReplayFloor floor, NestSettings settings) {
        this(vertex, slots, store, outputStream, axes, chainsByOrdinal, floor, settings, NestClock.SYSTEM);
    }

    /** All of it, sweeping on {@code clock} rather than on the system's. */
    public AssemblerProcessor(NestVertex vertex, List<EmbedSlot> slots, NestStore<RootAssembly> store,
            String outputStream, ChainAxes axes, Map<Integer, List<String>> chainsByOrdinal,
            ReplayFloor floor, NestSettings settings, NestClock clock) {
        this(vertex, slots, store, outputStream, axes, chainsByOrdinal, floor, settings, clock,
                NestSendPolicy.within(0L));
    }

    /** All of it, sending as {@code sending} allows rather than as each drain settles. */
    public AssemblerProcessor(NestVertex vertex, List<EmbedSlot> slots, NestStore<RootAssembly> store,
            String outputStream, ChainAxes axes, Map<Integer, List<String>> chainsByOrdinal,
            ReplayFloor floor, NestSettings settings, NestClock clock, NestSendPolicy sending) {
        this(vertex, slots, store, outputStream, axes, chainsByOrdinal, floor, settings, clock, sending, null);
    }

    /**
     * All of the above, able to hand a subtree over to another document through {@code parking}.
     *
     * <p>Null where a run has nowhere to hand one through, which is not a degraded store but a different
     * answer: an element that still holds a subtree then stays in the document it is in rather than being
     * taken apart. A stale copy is a document that disagrees with its source and can be seen to; rows read
     * out of one document and handed nowhere are gone, with nothing anywhere reporting it.
     */
    public AssemblerProcessor(NestVertex vertex, List<EmbedSlot> slots, NestStore<RootAssembly> store,
            String outputStream, ChainAxes axes, Map<Integer, List<String>> chainsByOrdinal,
            ReplayFloor floor, NestSettings settings, NestClock clock, NestSendPolicy sending,
            NestStore<ParkedSubtree> parking) {
        // A run that hands nothing over needs nowhere to put what it gives up on, and one that does is built
        // with the channel below. Left as something that fails loudly rather than as a channel that discards:
        // reaching it would mean rows being dropped where the code says they are handed on.
        this(vertex, slots, store, outputStream, axes, chainsByOrdinal, floor, settings, clock, sending,
                parking, (from, released) -> {
                    throw new IllegalStateException(
                            "a hand-over was given up on with nowhere to put it: " + from.name());
                });
    }

    /** The whole of it, with somewhere to put a hand-over nobody ever collected. */
    public AssemblerProcessor(NestVertex vertex, List<EmbedSlot> slots, NestStore<RootAssembly> store,
            String outputStream, ChainAxes axes, Map<Integer, List<String>> chainsByOrdinal,
            ReplayFloor floor, NestSettings settings, NestClock clock, NestSendPolicy sending,
            NestStore<ParkedSubtree> parking, NestDeadLetter deadLetter) {
        this(vertex, slots, store, outputStream, axes, chainsByOrdinal, floor, settings, clock, sending,
                parking, deadLetter, Map.of());
    }

    /**
     * All of the above, with the rows this tree's levels point at reachable through {@code referenced} -
     * one store per namespace a slot names. Empty for a tree that points at nothing, which is every tree
     * written before there was a second direction.
     */
    public AssemblerProcessor(NestVertex vertex, List<EmbedSlot> slots, NestStore<RootAssembly> store,
            String outputStream, ChainAxes axes, Map<Integer, List<String>> chainsByOrdinal,
            ReplayFloor floor, NestSettings settings, NestClock clock, NestSendPolicy sending,
            NestStore<ParkedSubtree> parking, NestDeadLetter deadLetter,
            Map<String, NestStore<Map<String, Object>>> referenced) {
        this(vertex, slots, store, outputStream, axes, chainsByOrdinal, floor, settings, clock,
                sending, parking, deadLetter, referenced, false);
    }

    /** A bounded preview may settle absent references once all of its finite inputs have completed. */
    public AssemblerProcessor(NestVertex vertex, List<EmbedSlot> slots, NestStore<RootAssembly> store,
            String outputStream, ChainAxes axes, Map<Integer, List<String>> chainsByOrdinal,
            ReplayFloor floor, NestSettings settings, NestClock clock, NestSendPolicy sending,
            NestStore<ParkedSubtree> parking, NestDeadLetter deadLetter,
            Map<String, NestStore<Map<String, Object>>> referenced,
            boolean settleMissingReferencesOnComplete) {
        this(vertex, slots, store, outputStream, axes, chainsByOrdinal, floor, settings, clock, sending,
                parking, deadLetter, referenced, settleMissingReferencesOnComplete, Map.of());
    }

    public AssemblerProcessor(NestVertex vertex, List<EmbedSlot> slots, NestStore<RootAssembly> store,
            String outputStream, ChainAxes axes, Map<Integer, List<String>> chainsByOrdinal,
            ReplayFloor floor, NestSettings settings, NestClock clock, NestSendPolicy sending,
            NestStore<ParkedSubtree> parking, NestDeadLetter deadLetter,
            Map<String, NestStore<Map<String, Object>>> referenced, boolean settleMissingReferencesOnComplete,
            Map<String, LookupSnapshot> lookupSnapshots) {
        this.snapshotAxes = axes;
        this.snapshotInputs = axes == null ? Set.of() : chainsByOrdinal.values().stream()
                .flatMap(List::stream).collect(java.util.stream.Collectors.toUnmodifiableSet());
        this.rootInput = axes == null || chainsByOrdinal.getOrDefault(0, List.of()).isEmpty()
                ? null : chainsByOrdinal.get(0).getFirst();
        this.lookupSnapshots = Map.copyOf(lookupSnapshots);
        this.referenced = Map.copyOf(referenced);
        this.parking = parking;
        this.deadLetter = Objects.requireNonNull(deadLetter, "deadLetter");
        this.settleMissingReferencesOnComplete = settleMissingReferencesOnComplete;
        this.vertex = Objects.requireNonNull(vertex, "vertex");
        this.receivesRootHandovers = parking != null && vertex.inbound().stream()
                .anyMatch(edge -> edge.pathId().isEmpty() && edge.tracksKeyChanges());
        this.slots = List.copyOf(slots);
        this.hasReferenceSlots = containsReferenceSlot(this.slots);
        this.rollupBoundary = rollupBoundaryOf(this.slots);
        // An alternative whose snapshot nothing is tracking has no moment at which its absence becomes known,
        // so it is settled from the start: the document renders whichever alternative is live, and a row
        // turning up later under an earlier one redraws it. Holding the document instead would hold it for
        // ever wherever only a later alternative names a row - which is the case alternatives exist for.
        for (String alternative : alternativeLookups(this.slots)) {
            if (!this.lookupSnapshots.containsKey(alternative)) {
                completedObjectLookups.add(alternative);
            }
        }
        this.store = Objects.requireNonNull(store, "store");
        this.rootBatch = store instanceof MapNestStore<?> map && map.batchesRoots() && hasDirectOwnedSnapshotShape()
                ? new RootStateBatch(store, clock) : null;
        this.outputStream = Objects.requireNonNull(outputStream, "outputStream");
        this.sending = Objects.requireNonNull(sending, "sending");
        this.batchDeepSnapshots = vertex.pathId().isEmpty() && sending.foldingAllowed()
                && store instanceof MapNestStore<?> map && map.batchesRoots()
                && slots.stream().anyMatch(slot -> !slot.children().isEmpty());
        // What lowers the bound is a document changed and waiting for its window: it survives a restart in
        // the state, and nothing will ever send it, because no further event is due for that root. An
        // orphan waiting for its ancestor is the other case and is not counted - it is in the document's
        // own state, written through as the drain settles, and comes out when the ancestor arrives.
        this.bounds = axes == null ? null : new LevelBounds(chainsByOrdinal, axes, this::lowestUnsentOn);
        this.floor = Objects.requireNonNull(floor, "floor");
        this.elementLimit =
                Objects.requireNonNull(settings, "settings").elementsAllowedIn(vertex.mapName());
        this.pendingLimit = settings.pendingAllowedIn(vertex.mapName());
        this.tombstoneLimit = settings.tombstonesAllowedIn(vertex.mapName());
        this.migrationBatch = settings.migrationBatchIn(vertex.mapName());
        this.parkingLimit = settings.parkingAllowedIn(vertex.mapName());
        this.migrationProtection = settings.migrationProtectionIn(vertex.mapName());
        this.clock = Objects.requireNonNull(clock, "clock");
        if (!vertex.isAssembler()) {
            throw new IllegalArgumentException("a resolver does not assemble documents: " + vertex.name());
        }
    }

    @Override
    public boolean isCooperative() {
        return false;
    }

    /**
     * Run when there is nothing arriving: the moment to forget the deleted roots that can no longer come
     * back. It sits here rather than on the path a change takes because reading the durable plane costs
     * more than assembling a document does, and because reclaiming memory later than possible costs
     * nothing - what a busy operator postpones, an idle one does.
     */
    @Override
    public boolean tryProcess() {
        return failures.recording(this::tryProcessRecording);
    }

    private boolean tryProcessRecording() {
        if (prepared != null) {
            if (!preparedDue()) return true;
            if (!flushPrepared()) return false;
        }
        if (!pendingSnapshots.isEmpty() && pendingSnapshots.peekFirst().saved().isDone()) drainSnapshotWrites();
        if (rootBatch != null && rootBatch.pending() && !rootBatch.due()) return true;
        if (!flush()) {
            return false;
        }
        collectWhatIsOwed();
        // After the look for what may still land and before anything is said about the frontier: an entry
        // given up on stops holding it, and saying so on the same turn is what keeps a move that is never
        // coming from costing a chain more than its protection.
        giveUpOnHandOversNobodyCollected();
        if (!sendWhatWindowsHaveRunOutOn()) {
            return false;
        }
        if (!passOnWhatOwesNothing()) {
            return false;
        }
        weighDeletedRoots();
        forgetDeletionsReplayCannotReach();
        // Only after the documents above have gone out, for the usual reason: a bound offered ahead of what is
        // queued behind it would say it had left.
        return (!forgetHandOversThatHaveLanded() || bounds == null || bounds.release(this::offerBound))
                && releaseReplicaSnapshotBounds();
    }

    /**
     * Lets go of the holds on hand-overs that are no longer in the parking area, and answers whether any were
     * let go of.
     *
     * <p><b>The parking area is what is asked, not what this instance did.</b> A hand-over is between two
     * documents whose keys are on different partitions, so the instance that let a subtree go and the instance
     * that takes it in are, in the normal case, different instances - and taking it in is the only thing that
     * ever removes the record locally. Measured: with the two on separate instances the hold was never let go
     * of at all, so the chain stayed pinned at the change that started the move for the life of the job, every
     * count reading healthy. Absence from the parking area is a condition both of them can see.
     */
    private boolean forgetHandOversThatHaveLanded() {
        if (parking == null || handedOver.isEmpty()) {
            return false;
        }
        boolean letGo = false;
        Iterator<Map.Entry<ParkedSubtree.At, Held>> outstanding = handedOver.entrySet().iterator();
        while (outstanding.hasNext()) {
            if (parking.load(outstanding.next().getKey()) == null) {
                outstanding.remove();
                letGo = true;
            }
        }
        return letGo;
    }

    /**
     * Gives up on the hand-overs nobody has collected within their protection, handing what was parked to the
     * dead-letter channel and letting go of the hold.
     *
     * <p>Without it the unhealthy case has no end. What finishes a hand-over is the other half of the move
     * being worked, and a half that is never coming leaves rows parked for the life of the job and - the part
     * that costs more - leaves the durable frontier pinned at the change that moved them, so a source's read
     * position never advances past it while every count reads healthy.
     *
     * <p><b>Handed over rather than dropped.</b> These rows were read out of a document and will not be sent
     * again by anything, so dropping them loses data that no assertion about a document could ever see. And
     * the hold is released in the same breath, deliberately: an entry given up on is no longer something a
     * replay would finish, so keeping the frontier beneath it would be waiting for what has already been
     * decided against.
     */
    private void giveUpOnHandOversNobodyCollected() {
        if (parking == null || handedOver.isEmpty()) {
            return;
        }
        long now = clock.millis();
        Iterator<Map.Entry<ParkedSubtree.At, Held>> outstanding = handedOver.entrySet().iterator();
        while (outstanding.hasNext()) {
            Map.Entry<ParkedSubtree.At, Held> entry = outstanding.next();
            Held held = entry.getValue();
            if (now - held.parkedAt() < migrationProtection) {
                continue;
            }
            ParkedSubtree waiting = parking.load(entry.getKey());
            if (waiting != null) {
                Duration heldFor = Duration.ofMillis(now - held.parkedAt());
                waiting.changes().forEach(change ->
                        deadLetter.unassemblable(vertex, new ReleasedChild(change, heldFor)));
                for (int piece = 1; piece <= waiting.batches(); piece++) {
                    ParkedSubtree more = parking.load(entry.getKey().piece(piece));
                    if (more != null) {
                        more.changes().forEach(change ->
                                deadLetter.unassemblable(vertex, new ReleasedChild(change, heldFor)));
                    }
                }
                letGoOf(entry.getKey(), waiting.batches());
            }
            owed.remove(entry.getKey());
            outstanding.remove();
            // No new input is required after the last parked change was accepted by dead letter.
            if (bounds != null) boundReleasePending = true;
        }
    }

    /**
     * Drops what is left of the roots whose deletion has gone downstream and can no longer come back.
     *
     * <p>Held to the sweep interval, which is what the interval is for. Each pass reads back every
     * candidate document and then asks where each chain the deletion covered would resume - and that
     * second question crosses to the durable plane once per chain, uncached. A candidate that is not
     * droppable yet stays a candidate, so without the interval those reads repeat as fast as the idle
     * loop turns, for as long as the frontier has not passed the deletion.
     */
    private void weighDeletedRoots() {
        if (deleted.isEmpty()) {
            return;
        }
        long now = clock.millis();
        if (weighedAt != null && now - weighedAt < SWEEP_INTERVAL_MILLIS) {
            return;
        }
        weighedAt = now;
        Iterator<Map.Entry<Object, Map<String, ChainPosition>>> candidates = deleted.entrySet().iterator();
        while (candidates.hasNext()) {
            Map.Entry<Object, Map<String, ChainPosition>> candidate = candidates.next();
            RootAssembly assembly = store.load(candidate.getKey());
            if (assembly == null) {
                candidates.remove();
            } else if (assembly.rootPresent()) {
                candidates.remove();
            } else if (receivesRootHandovers && (assembly.leafDepartureCount() > 0
                    || replicaSnapshotRows == null && assembly.elements() > 0)) {
                // A reused root key needs the matching children even after its old output is retired.
                // Without discovery, the current relation is the only way to find them again.
                candidates.remove();
            } else if (forgettable(assembly, candidate.getValue())) {
                retireRootDeleteReceipts(candidate.getKey(), assembly);
                store.remove(candidate.getKey());
                candidates.remove();
            }
        }
    }

    /**
     * Drops the records of deletion whose deletions a restart could no longer replay. Here rather than where
     * a change is applied because it reads the durable plane, and because dropping one later than possible
     * costs an entry while dropping it earlier costs a deleted row coming back.
     *
     * <p>Held to the same interval as the sweep above, for the reason that one is: a vertex with nothing
     * arriving is asked to make progress over and over, and each pass reads back a bounded set of documents keeping a
     * record. A document whose records are not droppable yet stays a candidate, so without an interval those
     * reads would repeat as fast as the idle loop turns.
     */
    private void forgetDeletionsReplayCannotReach() {
        if (keeping.isEmpty()) {
            return;
        }
        long now = clock.millis();
        if (forgottenAt != null && now - forgottenAt < SWEEP_INTERVAL_MILLIS) {
            return;
        }
        forgottenAt = now;
        // A sweep uses one durable position per stream. Retained keys rotate so later candidates get a turn.
        Map<String, Optional<SourceOrder>> sampled = new LinkedHashMap<>();
        ReplayFloor sweepFloor = stream -> sampled.computeIfAbsent(stream, floor::of);
        ReplayFloor leafFloor = leafDepartureFloor(sweepFloor);
        int candidates = Math.min(keeping.size(), TOMBSTONE_SWEEP_ROOTS);
        for (int i = 0; i < candidates; i++) {
            Object key = keeping.getFirst();
            RootAssembly assembly = store.load(key);
            keeping.removeFirst();
            if (assembly == null) continue;
            boolean forgotLeaves = hasSweepableLeafDepartures(assembly) && !isOwedAHandOver(key)
                    && assembly.forgetLeafDeparturesBelow(leafFloor);
            if (forgotLeaves && assembly.leafDepartureCount() == 0 && assembly.neverHeldARootOrAnyChildren()) {
                store.remove(key);
                continue;
            }
            if (assembly.forgetDeletionsBelow(sweepFloor) > 0 || forgotLeaves) {
                store.save(key, assembly);
            }
            if (assembly.tombstones() > 0 || hasSweepableLeafDepartures(assembly)) {
                keeping.addLast(key);
            }
        }
    }

    private boolean hasSweepableLeafDepartures(RootAssembly assembly) {
        return !receivesRootHandovers && assembly.leafDepartureCount() > 0;
    }

    private ReplayFloor leafDepartureFloor(ReplayFloor durable) {
        // A durable floor rules out restart replay. The combined input bound also rules out an
        // older arrival still queued on the other edge of this execution.
        return chain -> bounds == null ? Optional.empty() : bounds.lastOfferedOn(chain).flatMap(input ->
                durable.of(chain).map(replay -> input.compareTo(replay) < 0 ? input : replay));
    }

    /**
     * Whether what is left of a deleted root can be dropped: the assembly is holding nothing it has not
     * shown anyone, and every position its deletion covered sits below where a restart would resume.
     *
     * <p>A chain whose floor is not known holds the whole thing back. That is the safe way round: dropping
     * the record early lets a replayed insert build the root again with nothing left to say it was deleted,
     * whereas dropping it late costs one entry until the next sweep.
     */
    private boolean forgettable(RootAssembly assembly, Map<String, ChainPosition> covered) {
        if (assembly.leafDepartureCount() > 0 || !assembly.lowestHeldByChain().isEmpty()) {
            return false;
        }
        for (Map.Entry<String, ChainPosition> position : covered.entrySet()) {
            Optional<SourceOrder> resumesAt = floor.of(position.getKey());
            if (resumesAt.isEmpty() || position.getValue().order().compareTo(resumesAt.get()) >= 0) {
                return false;
            }
        }
        return !covered.isEmpty();
    }

    /** Resolves where this vertex writes down what killed it; see {@link NestFailureRecording}. */
    @Override
    protected void init(Processor.Context context) {
        this.failures = NestFailureRecording.of(context);
        this.timer = StageTimer.of(stage(), context);
        this.logger = context.logger();
        observation.set(NodeFlowObservation.forNest(context, logicalNode));
        for (var stage : outputStages) stage.init(context);
    }

    @Override
    public void provideDynamicMetrics(MetricDescriptor descriptor, MetricsCollectionContext context) {
        NodeFlowObservation measured = observation.get();
        if (measured != null) measured.collect(descriptor, context);
        for (var stage : outputStages) stage.collect(descriptor, context);
    }

    private NestOutputHistory initialOutputs;
    private final List<MeasuredOutputStage> outputStages = new ArrayList<>();
    private long outputStageNanos;

    AssemblerProcessor withOutputStages(List<NestBinding.OutputStage> stages) {
        for (var stage : stages) outputStages.add(new MeasuredOutputStage(stage.node(), stage.factory().get()));
        return this;
    }

    private final class MeasuredOutputStage implements TransformPort {
        private final String node;
        private final TransformPort port;
        private final java.util.concurrent.atomic.AtomicReference<NodeFlowObservation> observation =
            new java.util.concurrent.atomic.AtomicReference<>();

        MeasuredOutputStage(String node, TransformPort port) {
            this.node = node;
            this.port = port;
        }

        void init(Processor.Context context) {
            observation.set(NodeFlowObservation.forTransform(context, node));
        }

        @Override
        public List<Envelope> transform(Envelope row) {
            var measured = observation.get();
            if (measured == null || row.op() == Op.DDL) return port.transform(row);
            long started = System.nanoTime();
            List<Envelope> result = null;
            try {
                result = port.transform(row);
                return result;
            } finally {
                long finished = System.nanoTime();
                outputStageNanos += finished - started;
                measured.recordTransform(started, finished, result != null, result == null ? 0 : result.size());
            }
        }

        void collect(MetricDescriptor descriptor, MetricsCollectionContext context) {
            var measured = observation.get();
            if (measured != null) measured.collect(descriptor, context);
        }

        @Override
        public void close() {
            if (observation.get() != null) observation.get().stop();
            port.close();
        }
    }

    @Override public void close() {
        try {
            drainSnapshotWrites();
        } finally {
            if (observation.get() != null) observation.get().stop();
            outputStages.forEach(TransformPort::close);
        }
    }

    AssemblerProcessor withOutputTargets(List<NestBinding.OutputTarget> targets) {
        if (!targets.isEmpty()) initialOutputs = NestOutputHistory.fresh(targets);
        return this;
    }

    private RootAssembly newAssembly() {
        var assembly = new RootAssembly();
        if (initialOutputs != null) assembly.outputHistory(initialOutputs);
        return assembly;
    }

    private NestOutputHistory history(RootAssembly assembly) {
        var history = assembly.outputHistory();
        if (history == null || !initialOutputs.outputs().keySet().equals(history.outputs().keySet())) {
            throw RootMoveAcks.unconfirmed(vertex);
        }
        return history;
    }

    private Envelope recordOutput(RootAssembly assembly, Envelope document) {
        if (initialOutputs == null) return document;
        var projected = NestOutputReplay.project(document, outputStages, vertex);
        var change = history(assembly).emit(vertex, document, projected,
                document.after() == null ? document.positions() : assembly.covered());
        assembly.outputHistory(change.next());
        return change.row();
    }

    AssemblerProcessor withReplicaLookups(Map<String, NestBinding.ReplicaLookup> lookups) {
        return withReplicaLookups(lookups, NestBinding.ReplicaLookups.NONE);
    }

    AssemblerProcessor withReplicaLookups(Map<String, NestBinding.ReplicaLookup> lookups,
            NestBinding.ReplicaLookups batches) {
        replicaBatches = batches;
        replicaLookups = Map.copyOf(lookups);
        return this;
    }

    private Map<List<String>, NestLocalKey> localKeys = Map.of();

    AssemblerProcessor withLocalKeys(Map<List<String>, NestLocalKey> keys) {
        localKeys = Map.copyOf(keys);
        return this;
    }

    AssemblerProcessor withReplicaSnapshotRows(NestBinding.ReplicaSnapshotRows snapshotRows) {
        replicaSnapshotRows = snapshotRows;
        retainedChildKeys.clear();
        if (snapshotRows == null) {
            snapshotBranches = List.of();
            coveredSnapshotOrdinals = Set.of();
            return this;
        }
        snapshotBranches = snapshotRows.branches();
        for (var branch : snapshotBranches) {
            if (branch.lookup() != null) continue;
            var fields = new LinkedHashSet<>(snapshotRows.rowKey(branch.ordinal()));
            fields.addAll(branch.identity());
            fields.addAll(branch.relation().rowKey());
            fields.addAll(branch.relation().on().keySet());
            for (var child : snapshotBranches) {
                if (child.parentPath().equals(branch.edge().pathId())) fields.addAll(child.relation().on().values());
            }
            retainedChildKeys.put(branch.ordinal(), List.copyOf(fields));
        }
        coveredSnapshotOrdinals = !snapshotBranches.isEmpty()
                ? Set.of() : Set.copyOf(snapshotRows.coveredOrdinals());
        return this;
    }

    AssemblerProcessor withRootHandoverTransport(com.hazelcast.core.HazelcastInstance originalMember) {
        member = originalMember;
        return this;
    }

    // Times each drain of arrivals, which is this stage's unit of work.
    private StageTimer timer = StageTimer.none(Stage.NEST);

    @Override
    public void process(int ordinal, Inbox inbox) {
        long started = timer.begin();
        try {
            failures.recording(() -> {
                processRecording(ordinal, inbox);
                return null;
            });
        } finally {
            timer.end(started);
        }
    }

    // Read-ahead belongs to one process call; null values represent confirmed absent keys.
    private final Map<Object, RootAssembly> prefetchedRoots = new LinkedHashMap<>();

    private void processRecording(int ordinal, Inbox inbox) {
        if (!flushReady()) {
            return;
        }
        NestInbound edge = vertex.inbound().get(ordinal);
        if (prepared != null && (preparedEdge != edge || preparedDue() || !(inbox.peek() instanceof NestSnapshotBatch))
                && !flushPrepared()) return;
        if (!pendingSnapshots.isEmpty() && (ordinal != 0 || !containsOnlyReads(inbox))) drainSnapshotWrites();
        Map<Object, Touched> touched = new LinkedHashMap<>();
        boolean snapshotWaves = canUseSnapshotWaves(edge);
        boolean childSnapshotWaves = canUseChildSnapshotWaves(edge);
        boolean batchSnapshotSettlement = batchDeepSnapshots && containsOnlyDeepSnapshotRows(edge, inbox);
        boolean rootReadAhead = canPrefetchRootReads(edge);
        boolean guardedTouchReadAhead = edge.carriesTouches() && vertex.pathId().isEmpty();
        boolean ownedChildSnapshotWrites = childSnapshotWaves && sending.foldingAllowed()
                && hasDirectOwnedSnapshotShape() && containsOnlyReads(inbox);
        boolean ownedRootWaves = relations == null && rootReadAhead && hasDirectOwnedSnapshotShape();
        int checkedChanges = 0;
        Map<String, Map<Object, Map<String, Object>>> leafReferences = null;
        try {
            for (Object item; (item = inbox.peek()) != null; ) {
                if (RootMoveAcks.payload(item) instanceof Tuple2<?, ?> membership
                        && membership.f1() instanceof NestMembership.Update update) {
                    if (!touched.isEmpty()) {
                        settle(touched);
                        touched.clear();
                        if (!flush()) return;
                    }
                    acceptMembership(edge, item, (Envelope) membership.f0(), update);
                    inbox.remove();
                    if (!flush()) return;
                    continue;
                }
                if (item instanceof NestSnapshotBatch batch) {
                    if (!touched.isEmpty()) {
                        settle(touched);
                        touched.clear();
                        if (!flush()) return;
                    }
                    if (prepared != null && (preparedDue() || !prepared.canAppend(batch)) && !flushPrepared()) return;
                    if (prepared == null) {
                        prepared = batch;
                        preparedEdge = edge;
                        preparedAt = clock.millis();
                    } else {
                        prepared.append(batch);
                    }
                    inbox.remove();
                    if (!prepared.more() && !flushPrepared()) return;
                    continue;
                }
                if (prepared != null && !flushPrepared()) return;
                if (item instanceof Tuple2<?, ?> pair && pair.f1() instanceof NestSnapshotProcessor.Tree) {
                    if (!touched.isEmpty()) {
                        settle(touched);
                        touched.clear();
                        if (!flush()) return;
                    }
                    int consumed = processPrepared(edge, inbox, (Envelope) pair.f0());
                    while (consumed-- > 0) inbox.remove();
                    if (!flush()) return;
                    continue;
                }
                if (!pendingSnapshots.isEmpty() && !(item instanceof Envelope read && read.op() == Op.READ)) {
                    drainSnapshotWrites();
                }
                // A replica drain needs all of its new images before selecting missing siblings.
                Object leafRoot = relations == null && replicaSnapshotRows == null ? independentLeafRoot(edge, item) : null;
                if (leafRoot != null) {
                    if (!touched.isEmpty()) {
                        settle(touched, false, false, null, ownedChildSnapshotWrites);
                        touched.clear();
                        if (!flush()) return;
                    }
                    rootBatch.beforeRead(leafRoot);
                    if (!flushReady()) return;
                    if (prefetchedRoots.isEmpty()) leafReferences = prefetchLeafReads(edge, leafRoot, inbox);
                    var references = prefetchedRoots.containsKey(leafRoot) ? leafReferences : null;
                    if (!processBatchedLeaf(edge, item, inbox, references)) return;
                    continue;
                }
                if (rootBatch != null && rootBatch.pending() && !flush()) return;
                if (replicaSnapshotRows != null && edge.pathId().isEmpty()
                        && !edge.carriesDepartures() && !edge.carriesTouches()
                        && item instanceof Envelope event && event.op() == io.tapstate.core.event.Op.READ) {
                    if (!touched.isEmpty()) {
                        settle(touched);
                        touched.clear();
                        if (!flush()) return;
                    }
                    processReplicaSnapshotWave(edge, inbox);
                    if (!flush()) return;
                    continue;
                }
                if (guardedTouchReadAhead && prefetchedRoots.isEmpty()) {
                    guardedTouchReadAhead = prefetchGuardedTouches(inbox, touched);
                }
                if (rootReadAhead && prefetchedRoots.isEmpty()) {
                    rootReadAhead = prefetchRootReads(inbox, touched);
                }
                if (ownedRootWaves && touched.isEmpty()) {
                    if (processOwnedRootSnapshotWave(inbox)) {
                        if (!flush()) return;
                        continue;
                    }
                    ownedRootWaves = false;
                }
                if (childSnapshotWaves && touched.isEmpty()) {
                    if (processChildSnapshotWave(edge, inbox)) {
                        if (!flush()) return;
                        continue;
                    }
                    // A failed probe is not repeated for every row of the same append drain.
                    childSnapshotWaves = false;
                }
                if (snapshotWaves && !snapshotRootsHaveHistory && touched.isEmpty() && processFreshSnapshotWave(inbox)) {
                    if (!flush()) return;
                } else {
                    if (checkedChanges == 0 && touched.isEmpty() && replicaSnapshotRows != null
                            && !edge.pathId().isEmpty() && !edge.isCascade() && sending.foldingAllowed()
                            && item instanceof Envelope change && change.position() != null
                            && (change.op() == Op.UPDATE || change.op() == Op.INSERT)) {
                        checkedChanges = awaitChanges(edge, inbox, change);
                    }
                    if (!processArrival(edge, item, inbox, touched, ownedChildSnapshotWrites,
                            batchSnapshotSettlement, checkedChanges > 0)) return;
                    if (checkedChanges > 0) checkedChanges--;
                }
            }
        } catch (RuntimeException failure) {
            // A refused transfer may already have applied the incoming root to its working copy.
            // Leave the uncommitted drain for replay instead of settling that partial document.
            if (initialOutputs != null || replicaSnapshotRows != null) touched.clear();
            throw failure;
        } finally {
            // Never carry unused state across another edge, an idle callback, or a failed drain.
            prefetchedRoots.clear();
            settleInput(touched, ownedChildSnapshotWrites, batchSnapshotSettlement);
        }
        // Here as well as on the idle path, because a vertex fed steadily on one key never reaches the idle
        // path at all - and the document whose window ran out while that was going on is the one nothing
        // else is coming for.
        if (rootBatch == null || !rootBatch.pending()) {
            collectWhatIsOwed();
            sendWhatWindowsHaveRunOutOn();
        }
    }

    private void acceptMembership(NestInbound edge, Object item, Envelope cause, NestMembership.Update update) {
        var touched = new LinkedHashMap<Object, Touched>();
        if (item instanceof Tuple2<?, ?> mail && mail.f0() instanceof RootMoveAcks.Ticket ticket) {
            handleRootHandover(edge, cause, ticket, touched);
        } else if (update.root()) {
            handle(edge, cause, touched);
        } else {
            handle(edge, new NestTouch(update.key(), cause.ts(), cause.positions(), false, false, update.last()), touched);
        }
        var document = touched.get(update.key());
        if (document != null && document.assembly.rootPresent()) {
            document.assembly.replaceMembership(update.elements());
            if (update.root()) document.assembly.absorb(cause.positions());
        }
        var references = update.references();
        if (relations != null) {
            var groups = new LinkedHashMap<Object, ReferenceReads>();
            references.replaceAll((name, selected) -> resolveSelections(
                    Objects.requireNonNull(replicaLookups.get(name)), selected, groups));
            groups.values().forEach(ReferenceReads::resolve);
        }
        settle(touched, false, false, references);
    }

    private Object independentLeafRoot(NestInbound edge, Object item) {
        if (rootBatch == null || edge.pathId().size() != 1 || edge.isCascade() || edge.carriesDepartures()
                || !(item instanceof Envelope event)
                || event.op() == io.tapstate.core.event.Op.READ || event.op() == io.tapstate.core.event.Op.DDL) return null;
        Map<String, Object> row = NestKeys.rowOf(event);
        List<Object> key = NestKeys.stateKeyOf(row, edge.keyFields(), vertex.mapName(), event.src(), "parent link");
        Map<String, Object> before = NestKeys.replacedRow(edge, event);
        if (before != null && (!key.equals(NestKeys.valuesOf(before, edge.keyFields(), vertex.mapName()))
                || !NestKeys.valuesOf(row, edge.elementKey(), vertex.mapName())
                        .equals(NestKeys.valuesOf(before, edge.elementKey(), vertex.mapName())))) return null;
        return key;
    }

    private Map<String, Map<Object, Map<String, Object>>> prefetchLeafReads(NestInbound edge,
            Object firstKey, Inbox inbox) {
        if (inbox.size() < 2) return null;
        Set<Object> keys = new LinkedHashSet<>();
        keys.add(firstKey);
        Iterator<Object> arrivals = inbox.iterator();
        long inputBytes = PayloadBytes.of((Envelope) arrivals.next());
        while (keys.size() < RootWrites.KEYS && arrivals.hasNext()) {
            Object item = arrivals.next();
            if (!(item instanceof Envelope event) || (event.after() == null && event.before() == null)) break;
            Object key;
            try {
                key = independentLeafRoot(edge, event);
            } catch (TapstateException invalidRow) {
                // Ordinary processing reports the error when it reaches this row.
                break;
            }
            if (key == null || rootBatch.contains(key) || keys.contains(key)) break;
            long weight = PayloadBytes.of(event);
            if (weight > RootWrites.BYTES - inputBytes) break;
            keys.add(key);
            inputBytes += weight;
        }
        if (keys.size() < 2) return null;
        prefetchRootStates(keys);
        // On this shallow shape a leaf cannot change any of the root's direct reference keys.
        return resolveReferences(prefetchedRoots.values(), Function.identity());
    }

    private boolean processBatchedLeaf(NestInbound edge, Object item, Inbox inbox,
            Map<String, Map<Object, Map<String, Object>>> references) {
        Map<Object, Touched> leaf = new LinkedHashMap<>();
        handle(edge, item, leaf);
        settle(leaf, false, false, references, false, true);
        inbox.remove();
        return flushReady();
    }

    private boolean processArrival(NestInbound edge, Object item, Inbox inbox, Map<Object, Touched> touched,
            boolean ownedSnapshot, boolean batchSnapshotSettlement, boolean checked) {
        if (item instanceof Tuple2<?, ?> mail && mail.f0() instanceof RootMoveAcks.Ticket ticket) {
            handleRootHandover(edge, mail.f1(), ticket, touched);
        } else {
            handle(edge, item, touched, checked);
        }
        inbox.remove();
        // Append settles each version; folding keeps at most one bounded drain of distinct roots.
        // A recaptured delete may have another ring position. Preserve the original
        // unconfirmed effect before a later delivery can replace its tombstone.
        boolean replay = initialOutputs != null && item instanceof Envelope change && change.op() == Op.DELETE
                && touched.values().stream().anyMatch(root -> root.replayDelete);
        if (replay || !sending.foldingAllowed() || touched.size() >= (replicaSnapshotRows == null
                ? DrainFolding.MAX_KEYS_HELD : RootWrites.KEYS)) {
            settleInput(touched, ownedSnapshot, batchSnapshotSettlement);
            touched.clear();
            return flush();
        }
        return true;
    }

    private void handleRootHandover(NestInbound edge, Object payload, RootMoveAcks.Ticket ticket,
            Map<Object, Touched> touched) {
        var discovered = payload instanceof Tuple2<?, ?> pair && pair.f1() instanceof NestSnapshotProcessor.Tree tree
                ? tree : null;
        if (discovered != null) payload = ((Tuple2<?, ?>) payload).f0();
        boolean leaving = payload instanceof Tuple2<?, ?>;
        Envelope event = leaving ? (Envelope) ((Tuple2<?, ?>) payload).f1() : (Envelope) payload;
        var destination = NestKeys.stateKeyOf(event.after(), vertex.partitionKey(), vertex.mapName(),
                event.src(), "root identity");
        Object local = leaving ? ((Tuple2<?, ?>) payload).f0() : destination;
        var order = NestKeys.orderOf(event);
        Touched document = movedRoot(local, event, order, touched);
        if (document == null) {
            // The later root may still be part of the current drain. Return its credit only once
            // that state is durable; never detach the replacement's children during replay.
            var later = touched.get(local);
            if (later == null) RootMoveAcks.acknowledge(member, vertex, ticket, leaving);
            else later.confirmAfterSave(ticket, leaving);
            return;
        }
        document.moveTicket = ticket;
        handle(edge, payload, touched);
        if (!(leaving ? document.assembly.rootDeletedAt(order) : document.assembly.hasRootAt(order))) {
            throw RootMoveAcks.unconfirmed(vertex);
        }
        if (discovered != null) applyDiscoveredChildren(document.assembly, discovered);
        var address = ParkedSubtree.At.ofRoot(destination);
        if (!leaving && owed.containsKey(address)) {
            awaitingRoot.put(address, ticket);
        } else {
            if (leaving) handedOver.remove(address);
            document.confirmAfterSave(ticket, leaving);
        }
    }

    private void settleInput(Map<Object, Touched> touched, boolean ownedSnapshot, boolean batchSnapshotSettlement) {
        if (!batchSnapshotSettlement || touched.size() < 2) {
            settle(touched, false, false, null, ownedSnapshot || replicaSnapshotRows != null && rootBatch != null);
            return;
        }
        // Group the distinct roots of the existing settlement and keep its output order.
        List<Envelope> outputs = new ArrayList<>();
        try {
            settle(touched, false, false, null, false, new RootWrites(true, false, outputs));
        } finally {
            // Jet replays from the durable frontier on failure. The drain must not write
            // the same failed group again from its finally block.
            touched.clear();
        }
        outgoing.addAll(outputs);
    }

    private static boolean containsOnlyDeepSnapshotRows(NestInbound edge, Inbox inbox) {
        if (edge.carriesTouches() || edge.carriesDepartures() || inbox.size() > MAX_SNAPSHOT_LOOKAHEAD) return false;
        for (Object item : inbox) {
            if (!isDeepSnapshotRow(edge, item)) return false;
        }
        return true;
    }

    private static boolean isDeepSnapshotRow(NestInbound edge, Object item) {
        if (item instanceof KeyedElement child && edge.isCascade()) {
            NestElement element = child.element();
            return element.order().seq() == SourceOrder.SNAPSHOT_SEQ && !element.deletion()
                    && element.movedFrom() == null && !element.departed() && snapshotPositions(element.positions());
        }
        return !edge.isCascade() && item instanceof Envelope row && row.op() == io.tapstate.core.event.Op.READ
                && row.after() != null && row.before() == null && snapshotPositions(row.positions());
    }

    private static boolean snapshotPositions(Map<String, ChainPosition> positions) {
        return positions.values().stream().allMatch(position ->
                position.order() != null && position.order().seq() == SourceOrder.SNAPSHOT_SEQ);
    }

    /** Every namespace a slot with alternatives reads from, at any depth of the tree. */
    private static Set<String> alternativeLookups(List<EmbedSlot> slots) {
        Set<String> found = new LinkedHashSet<>();
        for (EmbedSlot slot : slots) {
            if (slot.hasAlternatives()) {
                slot.references().forEach(reference -> found.add(reference.lookupMap()));
            }
            found.addAll(alternativeLookups(slot.children()));
        }
        return found;
    }

    private static boolean containsReferenceSlot(List<EmbedSlot> slots) {
        for (EmbedSlot slot : slots) {
            if (slot.isReference() || containsReferenceSlot(slot.children())) return true;
        }
        return false;
    }

    private boolean hasDirectOwnedSnapshotShape() {
        return slots.stream().allMatch(slot -> slot.children().isEmpty() && !slot.hasAlternatives()
                && (slot.isReference() ? slot.as() == io.tapstate.core.model.EmbedAs.OBJECT
                        : slot.as() == io.tapstate.core.model.EmbedAs.ARRAY));
    }

    /** Only a pure snapshot drain may group ordinary child settlements; append retains every version. */
    private boolean containsOnlyReads(Inbox inbox) {
        for (Object item : inbox) {
            if (item instanceof NestSnapshotBatch) continue;
            if (!(item instanceof Envelope row) || row.op() != io.tapstate.core.event.Op.READ) return false;
        }
        return true;
    }

    /** Read ahead only for validation-only reference words, never ordinary reference changes. */
    private boolean prefetchGuardedTouches(Inbox inbox, Map<Object, Touched> touched) {
        Set<Object> keys = new LinkedHashSet<>();
        long inputBytes = 0;
        int examined = 0;
        for (Object item : inbox) {
            if (++examined > DrainFolding.MAX_KEYS_HELD || !(item instanceof NestTouch word)
                    || !(word.onlyIfWaiting() || word.firstFiling())) break;
            if (waiting.contains(word.key()) || touched.containsKey(word.key())
                    || recentReferenceStates.containsKey(word.key())) continue;
            long bytes = StateWaveSize.of(word);
            if (bytes > RootWrites.BYTES - inputBytes) break;
            inputBytes += bytes;
            keys.add(word.key());
            if (keys.size() == RootWrites.KEYS) break;
        }
        if (keys.size() < 2) return false;
        Map<Object, RootAssembly> loaded = store.loadAll(keys);
        long retained = 0;
        for (Object key : keys) {
            RootAssembly state = loaded.get(key);
            long size = state == null ? 0 : StateWaveSize.of(state);
            if (size > RootWrites.BYTES - retained) return false;
            prefetchedRoots.put(key, state);
            retained += size;
        }
        return true;
    }

    private boolean referenceOnlyRootShape() {
        return vertex.pathId().isEmpty() && !slots.isEmpty()
                && slots.stream().allMatch(slot -> slot.isReference() && !slot.hasAlternatives()
                        && slot.as() == io.tapstate.core.model.EmbedAs.OBJECT && slot.children().isEmpty());
    }

    private boolean canPrefetchRootReads(NestInbound edge) {
        return vertex.pathId().isEmpty() && edge.pathId().isEmpty() && !edge.isCascade()
                && !edge.carriesTouches() && !edge.carriesDepartures() && !edge.tracksKeyChanges()
                && slots.stream().anyMatch(slot -> !slot.isReference()
                        && slot.as() == io.tapstate.core.model.EmbedAs.ARRAY);
    }

    /** Prefetch only; the ordinary drain still owns every mutation, write, and output. */
    private boolean prefetchRootReads(Inbox inbox, Map<Object, Touched> touched) {
        boolean snapshot = inbox.peek() instanceof Envelope first && first.op() == io.tapstate.core.event.Op.READ;
        if (!snapshot && rootBatch == null) return false;
        Set<Object> keys = new LinkedHashSet<>();
        long inputBytes = 0;
        int examined = 0;
        for (Object item : inbox) {
            if (++examined > DrainFolding.MAX_KEYS_HELD
                    || !(item instanceof Envelope event) || event.op() == io.tapstate.core.event.Op.DDL
                    || (event.op() == io.tapstate.core.event.Op.READ) != snapshot
                    || (event.after() == null && event.before() == null)) break;
            Object key;
            try {
                key = NestKeys.stateKeyOf(NestKeys.rowOf(event), vertex.partitionKey(), vertex.mapName(), event.src(), "root identity");
            } catch (TapstateException invalidRow) {
                // Report a malformed row only when ordinary processing reaches it.
                break;
            }
            long weight = PayloadBytes.of(event);
            if (weight > RootWrites.BYTES - inputBytes) break;
            inputBytes += weight;
            if (touched.containsKey(key)) continue;
            if (!keys.add(key) || keys.size() == RootWrites.KEYS) break;
        }
        return keys.size() >= 2 && prefetchRootStates(keys);
    }

    private boolean prefetchRootStates(Set<Object> keys) {
        // Known absence still admits a root to the wave; only unknown keys need backend reads.
        Set<Object> unknown = new LinkedHashSet<>(keys);
        unknown.removeIf(key -> recentReferenceStates.get(key) == ReferenceState.ABSENT);
        Map<Object, RootAssembly> loaded = unknown.isEmpty() ? Map.of() : store.loadAll(unknown);
        long retainedBytes = 0;
        boolean withinBudget = true;
        for (Object key : keys) {
            RootAssembly state = loaded.get(key);
            long weight = state == null ? 0 : StateWaveSize.of(state);
            if (weight > RootWrites.BYTES - retainedBytes) {
                // A loadAll response is key-bounded, not byte-streamed. Retain only bounded state,
                // and avoid repeatedly probing wide assemblies during the remainder of this drain.
                withinBudget = false;
                continue;
            }
            prefetchedRoots.put(key, state);
            retainedBytes += weight;
        }
        return withinBudget;
    }

    /** Only this distinct READ prefix may batch owned-root replacements; CDC keeps ordinary settlement. */
    private boolean processOwnedRootSnapshotWave(Inbox inbox) {
        Map<Object, Envelope> rows = new LinkedHashMap<>();
        for (Object item : inbox) {
            if (!(item instanceof Envelope event) || event.op() != io.tapstate.core.event.Op.READ
                    || (event.after() == null && event.before() == null)) break;
            Object key;
            try {
                key = NestKeys.stateKeyOf(NestKeys.rowOf(event), vertex.partitionKey(), vertex.mapName(), event.src(), "root identity");
            } catch (TapstateException invalidRow) {
                break;
            }
            // Only consume already bounded read-ahead, including known absence. No second read probe.
            if (!prefetchedRoots.containsKey(key) || rows.containsKey(key)) break;
            rows.put(key, event);
            if (rows.size() == RootWrites.KEYS) break;
        }
        if (rows.size() < 2 || (sending.foldingAllowed() && !snapshotKeysAreDistinct(inbox, rows.keySet()))) {
            return false;
        }
        Map<Object, Touched> wave = new LinkedHashMap<>();
        Map<String, Map<Object, Map<String, Object>>> snapshots = new LinkedHashMap<>();
        Map<String, Set<Object>> inspected = new LinkedHashMap<>();
        if (sending.foldingAllowed()) {
            // Keep reference reads grouped. Include held and incoming roots because an older
            // replay can leave the held reference unchanged; neither preview mutates held state.
            Map<Object, Touched> previews = new LinkedHashMap<>();
            int index = 0;
            for (var entry : rows.entrySet()) {
                RootAssembly held = prefetchedRoots.get(entry.getKey());
                if (held != null) previews.put(index++, new Touched(held, false));
                Envelope event = entry.getValue();
                RootAssembly incoming = newAssembly();
                incoming.applyRoot(NestKeys.rowOf(event), NestKeys.orderOf(event), event.positions());
                previews.put(index++, new Touched(incoming, true));
            }
            snapshots.putAll(resolveReferences(previews));
            long referenceBytes = snapshots.values().stream().flatMap(values -> values.values().stream())
                    .mapToLong(PayloadBytes::ofRow).sum();
            // The response is key-bounded, not streamed. Do not retain oversized reference batches.
            if (referenceBytes > RootWrites.BYTES) return false;
        }
        List<Envelope> admitted = new java.util.ArrayList<>();
        long bytes = 0;
        for (var entry : rows.entrySet()) {
            Object key = entry.getKey();
            Envelope event = entry.getValue();
            Touched document = touched(key, wave);
            document.ts = event.ts();
            document.inputBytes = PayloadBytes.of(event);
            document.assembly.applyRoot(NestKeys.rowOf(event), NestKeys.orderOf(event), event.positions());
            document.assembly.reconcileMissingObjects(slots);
            if (!sending.foldingAllowed()) readSnapshotReferences(document.assembly, snapshots, inspected);
            long renderedBytes = document.assembly.render(slots, snapshots).map(rendered -> PayloadBytes.of(
                    Envelope.insert(event.ts(), outputStream, rendered, null).withPositions(document.assembly.covered())
                            .withRemoved(document.assembly.embedsNotRendered(slots, rendered)))).orElse(0L);
            bytes += Math.max(StateWaveSize.of(document.assembly), Math.max(document.inputBytes, renderedBytes));
            admitted.add(event);
            // An inspected state has already been mutated. Include that final candidate, then stop;
            // settlement splits at the byte limit and writes an oversized state alone. Retention is
            // bounded by one budget plus one candidate, not a hard cap on a loadAll response.
            if (bytes >= RootWrites.BYTES) break;
        }
        settle(wave, false, false, snapshots, true);
        removeAcknowledgedSnapshotRows(inbox, admitted);
        return true;
    }

    private boolean canUseChildSnapshotWaves(NestInbound edge) {
        return vertex.pathId().isEmpty() && edge.pathId().size() == 1 && !edge.isCascade()
                && !edge.carriesTouches() && !edge.carriesDepartures() && !edge.tracksKeyChanges()
                && slots.stream().anyMatch(slot -> !slot.isReference() && slot.children().isEmpty()
                        && slot.as() == io.tapstate.core.model.EmbedAs.ARRAY
                        && slot.stateField().equals(edge.pathId().getFirst()));
    }

    /** Child snapshots can retain a bounded wave without publishing a rootless document. */
    private boolean processChildSnapshotWave(NestInbound edge, Inbox inbox) {
        List<Envelope> rows = new java.util.ArrayList<>();
        Set<Object> keys = new LinkedHashSet<>();
        long inputBytes = 0;
        for (Object item : inbox) {
            if (!(item instanceof Envelope event) || event.op() != io.tapstate.core.event.Op.READ
                    || rows.size() == DrainFolding.MAX_KEYS_HELD) break;
            Object key = NestKeys.stateKeyOf(NestKeys.rowOf(event), edge.keyFields(), vertex.mapName(), event.src(), "parent link");
            long weight = PayloadBytes.of(event);
            if ((!keys.contains(key) && keys.size() == RootWrites.KEYS)
                    || (!rows.isEmpty() && weight > RootWrites.BYTES - inputBytes)) break;
            keys.add(key); rows.add(event); inputBytes += weight;
        }
        if (keys.size() < 2) return false;
        Map<Object, RootAssembly> loaded = store.loadAll(keys);
        if (loaded.values().stream().anyMatch(RootAssembly::rootPresent)) return false;
        Map<Object, Touched> wave = new LinkedHashMap<>();
        keys.forEach(key -> {
            RootAssembly state = loaded.get(key);
            wave.put(key, new Touched(state == null ? newAssembly() : state, state == null));
        });
        for (Envelope event : rows) handle(edge, event, wave);
        ChildWrites writes = new ChildWrites();
        for (var entry : wave.entrySet()) {
            Touched document = entry.getValue();
            document.assembly.reconcileMissingObjects(slots);
            compactChildren(document);
            writes.add(entry.getKey(), document);
        }
        writes.flush();
        wave.forEach((key, document) -> {
            recentReferenceStates.remove(key);
            weighStoredRoot(key, document);
        });
        // Even a partially successful persistence wave leaves every input available for replay.
        removeAcknowledgedSnapshotRows(inbox, rows);
        return true;
    }

    /** Rootless direct-child snapshots retain every input until all bounded replacements succeed. */
    private final class ChildWrites {
        private final Map<Object, RootAssembly> replacements = new LinkedHashMap<>();
        private final Map<Object, byte[]> encoded = new LinkedHashMap<>();
        private final Set<Object> firstFilings = new LinkedHashSet<>();
        private long bytes;

        void add(Object key, Touched document) {
            long weight = stateBytes(document);
            if (!replacements.isEmpty() && weight > RootWrites.BYTES - bytes) flush();
            replacements.put(key, document.assembly);
            if (document.encoded != null) encoded.put(key, document.encoded);
            if (document.heldNothing) firstFilings.add(key);
            bytes += weight;
        }

        void flush() {
            if (replacements.isEmpty()) return;
            store.saveAllEncoded(replacements, firstFilings, encoded);
            replacements.clear(); firstFilings.clear(); encoded.clear(); bytes = 0;
        }
    }

    private boolean canUseSnapshotWaves(NestInbound edge) {
        return !snapshotRootsHaveHistory && referenceOnlyRootShape() && !edge.isCascade() && edge.pathId().isEmpty()
                && !edge.carriesTouches() && !edge.carriesDepartures() && !edge.tracksKeyChanges();
    }

    private boolean snapshotKeysAreDistinct(Inbox inbox, Set<Object> candidates) {
        Set<Object> seen = new LinkedHashSet<>();
        int examined = 0;
        for (Object item : inbox) {
            // A wider inbox uses the ordinary bounded folding drain instead of quadratic lookahead.
            if (++examined > MAX_SNAPSHOT_LOOKAHEAD) return false;
            if (!(item instanceof Envelope event) || event.op() != io.tapstate.core.event.Op.READ) return false;
            try {
                Object key = NestKeys.stateKeyOf(NestKeys.rowOf(event), vertex.partitionKey(), vertex.mapName(), event.src(), "root identity");
                if (candidates.contains(key) && !seen.add(key)) return false;
            } catch (TapstateException invalidRow) {
                // The ordinary path reports a malformed row at its original point in the drain.
                return false;
            }
        }
        return true;
    }

    private Map<Object, Envelope> nextSnapshotRoots(Inbox inbox) {
        return nextSnapshotRoots(inbox, RootWrites.KEYS);
    }

    private Map<Object, Envelope> nextSnapshotRoots(Inbox inbox, int limit) {
        Map<Object, Envelope> rows = new LinkedHashMap<>();
        long bytes = 0;
        for (Object item : inbox) {
            if (!(item instanceof Envelope event) || event.op() != io.tapstate.core.event.Op.READ
                    || rows.size() == limit) return rows;
            Object key = NestKeys.stateKeyOf(NestKeys.rowOf(event), vertex.partitionKey(), vertex.mapName(), event.src(), "root identity");
            if (rows.containsKey(key)) return rows;
            long weight = PayloadBytes.of(event);
            if (!rows.isEmpty() && weight > RootWrites.BYTES - bytes) return rows;
            rows.put(key, event);
            bytes += weight;
        }
        return rows;
    }

    // A partition owner may never receive the last row of a wave. Always release its
    // partial batch at the deadline, a change of observation or any input boundary.
    private boolean preparedDue() {
        return clock.millis() - preparedAt >= RootStateBatch.WAIT_MILLIS;
    }

    private boolean flushPrepared() {
        if (prepared != null) {
            var batch = prepared;
            prepared = null;
            int count = processPrepared(preparedEdge, batch.roots(), batch.first());
            if (count != batch.roots().size()) throw RootMoveAcks.unconfirmed(vertex);
        }
        return flush();
    }

    private boolean finishPreparedInput() {
        if (prepared == null && pendingSnapshots.isEmpty() && rootBatch == null) return true;
        if (!flushPrepared()) return false;
        drainSnapshotWrites();
        return true;
    }

    private long applyDiscoveredChildren(RootAssembly assembly, NestSnapshotProcessor.Tree tree) {
        long bytes = 0;
        for (var element : tree.elements()) {
            assembly.checkLocalOwner(localKeys.get(element.ref().pathId()), element, null);
            assembly.take(element);
            bytes += PayloadBytes.ofRow(element.fields());
        }
        return bytes;
    }

    private void refreshPreparedRootReferences(Map<String, Map<Object, Map<String, Object>>> resolved) {
        // Registration is acknowledged before this callback. Read its owner's current selection
        // here so a queued earlier wake cannot leave a root with its discovery-time image.
        for (var slot : slots) {
            if (!slot.isReference()) continue;
            for (var reference : slot.references()) {
                resolved.computeIfPresent(reference.lookupMap(),
                        (namespace, selected) -> readReferences(namespace, selected.keySet()));
            }
        }
    }

    private int processPrepared(NestInbound edge, Iterable<?> inbox, Envelope first) {
        var wave = new LinkedHashMap<Object, Touched>();
        var resolved = new LinkedHashMap<String, Map<Object, Map<String, Object>>>();
        int consumed = 0;
        long bytes = 0;
        java.util.UUID observation = null;
        for (var item : inbox) {
            if (!(item instanceof Tuple2<?, ?> pair) || !(pair.f1() instanceof NestSnapshotProcessor.Tree tree)
                    || !(pair.f0() instanceof Envelope event) || event.op() != first.op()) break;
            if (observation != null && !observation.equals(tree.wave())) break;
            observation = tree.wave();
            var key = NestKeys.stateKeyOf(event.after(), vertex.partitionKey(), vertex.mapName(), event.src(), "root identity");
            if (wave.containsKey(key) || consumed == RootWrites.KEYS || bytes >= RootWrites.BYTES) break;
            if (pendingSnapshots.size() >= 2 || pendingSnapshots.stream().anyMatch(batch -> batch.keys().contains(key))) {
                drainSnapshotWrites();
            }
            // A prepared snapshot wave has one root source and one snapshot position.
            boolean sameSnapshot = consumed > 0 && event.op() == Op.READ && first.position() != null
                    && first.src().equals(event.src()) && first.position().equals(event.position());
            handle(edge, event, wave, sameSnapshot);
            var document = wave.get(key);
            bytes += applyDiscoveredChildren(document.assembly, tree);
            tree.references().forEach((name, values) -> resolved.computeIfAbsent(name, n -> new LinkedHashMap<>()).putAll(values));
            bytes += PayloadBytes.of(event);
            consumed++;
        }
        if (first.op() == Op.READ) {
            refreshPreparedRootReferences(resolved);
            var writes = new RootWrites(replicaSnapshotRows.writes());
            settle(wave, true, true, resolved, false, writes);
        } else {
            settle(wave);
        }
        return consumed;
    }

    /** Apply each child in cursor order and settle its complete root as one state replacement. */
    private void processReplicaSnapshotWave(NestInbound rootEdge, Inbox inbox) {
        var roots = nextSnapshotRoots(inbox);
        var incoming = roots.keySet();
        if (pendingSnapshots.size() >= 2 || pendingSnapshots.stream()
                .anyMatch(batch -> !java.util.Collections.disjoint(batch.keys(), incoming))) drainSnapshotWrites();
        var observed = replicaSnapshotRows.read(List.copyOf(roots.values()));
        while (observed.isEmpty()) {
            if (roots.size() == 1) throw new IllegalStateException("replica reader did not diagnose an oversized root");
            roots = nextSnapshotRoots(inbox, roots.size() / 2);
            observed = replicaSnapshotRows.read(List.copyOf(roots.values()));
        }
        var children = new ArrayList<NestBinding.SnapshotChild>();
        for (var child : observed.orElseThrow()) {
            var edge = vertex.inbound().get(child.inboundOrdinal());
            if (edge.pathId().isEmpty() || edge.isCascade() || edge.carriesDepartures() || edge.carriesTouches()) {
                throw new IllegalStateException("replica snapshot row requires a direct child edge");
            }
            var row = child.row();
            var key = NestKeys.stateKeyOf(NestKeys.rowOf(row), edge.keyFields(), vertex.mapName(), row.src(), "parent link");
            // Store equality can be broader than NEST's typed routing equality.
            if (roots.containsKey(key)) children.add(child);
        }
        var wave = new LinkedHashMap<Object, Touched>();
        roots.values().forEach(event -> handle(rootEdge, event, wave));
        children.forEach(child -> handle(vertex.inbound().get(child.inboundOrdinal()), child.row(), wave));
        var receipts = replicaSnapshotRows.writes();
        if (receipts == null) {
            settle(wave, false, false, null, true);
        } else {
            settle(wave, false, false, null, false, new RootWrites(receipts));
        }
        removeAcknowledgedSnapshotRows(inbox, roots.values());
    }

    /** Distinct first snapshot roots may share I/O without merging any version of one key. */
    private boolean processFreshSnapshotWave(Inbox inbox) {
        Map<Object, Envelope> rows = nextSnapshotRoots(inbox);
        if (rows.size() < 2) return false;
        if (sending.foldingAllowed() && !snapshotKeysAreDistinct(inbox, rows.keySet())) return false;
        Set<Object> unknown = new LinkedHashSet<>(rows.keySet());
        unknown.removeIf(key -> recentReferenceStates.get(key) == ReferenceState.ABSENT);
        if (!unknown.isEmpty() && !store.loadAll(unknown).isEmpty()) {
            snapshotRootsHaveHistory = true;
            return false;
        }
        if (sending.foldingAllowed()) {
            // A folding drain already resolves its references together. Keep that property while
            // reducing the existing drain's key bound from 256 to 16; append still probes incrementally
            // below so a wide reference cannot multiply the values retained behind backpressure.
            Map<Object, Touched> wave = new LinkedHashMap<>();
            rows.forEach((key, event) -> {
                RootAssembly assembly = newAssembly();
                assembly.applyRoot(NestKeys.rowOf(event), NestKeys.orderOf(event), event.positions());
                Touched document = new Touched(assembly, true);
                document.ts = event.ts();
                document.inputBytes = PayloadBytes.of(event);
                wave.put(key, document);
                recentReferenceStates.remove(key);
            });
            settle(wave);
            removeAcknowledgedSnapshotRows(inbox, rows.values());
            return true;
        }
        Map<Object, Touched> wave = new LinkedHashMap<>();
        List<Envelope> admitted = new java.util.ArrayList<>();
        Map<String, Map<Object, Map<String, Object>>> snapshots = new LinkedHashMap<>();
        Map<String, Set<Object>> inspected = new LinkedHashMap<>();
        long retainedBytes = 0;
        var entries = rows.entrySet().iterator();
        while (entries.hasNext() && retainedBytes < RootWrites.BYTES) {
            var entry = entries.next();
            Envelope event = entry.getValue();
            RootAssembly assembly = newAssembly();
            assembly.applyRoot(NestKeys.rowOf(event), NestKeys.orderOf(event), event.positions());
            readSnapshotReferences(assembly, snapshots, inspected);
            long renderedBytes = assembly.render(slots, snapshots).map(rendered -> PayloadBytes.of(
                    Envelope.insert(event.ts(), outputStream, rendered, null).withPositions(assembly.covered())
                            .withRemoved(assembly.embedsNotRendered(slots, rendered)))).orElse(0L);
            long weight = Math.max(PayloadBytes.of(event), renderedBytes);
            if (!wave.isEmpty() && weight > RootWrites.BYTES - retainedBytes) break;
            Touched document = new Touched(assembly, true);
            document.ts = event.ts();
            document.inputBytes = PayloadBytes.of(event);
            wave.put(entry.getKey(), document);
            recentReferenceStates.remove(entry.getKey());
            admitted.add(event);
            retainedBytes += weight;
        }
        // Reuse exactly the reference snapshots weighed above; a concurrent edit is handled by its
        // existing wake, rather than replacing a small admitted row with a wide one during settlement.
        settle(wave, false, false, snapshots);
        removeAcknowledgedSnapshotRows(inbox, admitted);
        return true;
    }

    private static void removeAcknowledgedSnapshotRows(Inbox inbox, Collection<?> admitted) {
        for (Object event : admitted) {
            if (inbox.peek() != event) throw new IllegalStateException("snapshot roots changed before acknowledgement");
            inbox.remove();
        }
    }

    private void readSnapshotReferences(RootAssembly assembly,
            Map<String, Map<Object, Map<String, Object>>> snapshots, Map<String, Set<Object>> inspected) {
        assembly.referencesNeeded(slots).forEach((namespace, keys) -> {
            Set<Object> seen = inspected.computeIfAbsent(namespace, ignored -> new LinkedHashSet<>());
            Set<Object> unread = new LinkedHashSet<>(keys);
            unread.removeAll(seen);
            if (!unread.isEmpty()) {
                snapshots.computeIfAbsent(namespace, ignored -> new LinkedHashMap<>())
                        .putAll(readReferences(namespace, unread));
                seen.addAll(unread);
            }
        });
    }

    /**
     * Works out what this level may promise on the chain the bound travels on, and passes that on rather
     * than the bound itself. Everything its documents have taken in and not sent keeps the answer below it.
     *
     * <p>Anything already worked out goes first: a bound emitted ahead of the documents queued behind it
     * would claim they had left, and they are still right here.
     */
    @Override
    public boolean tryProcessWatermark(int ordinal, Watermark watermark) {
        if ((prepared != null || rootBatch != null || batchDeepSnapshots || !pendingSnapshots.isEmpty())
                && !flushPrepared()) return false;
        drainSnapshotWrites();
        observeLookupSnapshots(ordinal, watermark);
        if (!settleSnapshotWaiters()) {
            return false;
        }
        // Before the bound, and on this path as well as the other two, because a level whose rows have
        // stopped while its bounds have not is neither draining nor idle - the ordinary shape of a source
        // that has caught up. A window ending only on those two would hold its last version of every
        // document for as long as the bounds kept arriving.
        collectWhatIsOwed();
        if (!sendWhatWindowsHaveRunOutOn()) {
            return false;
        }
        if (!passOnWhatOwesNothing()) {
            return false;
        }
        if (bounds == null) {
            return true;
        }
        SourceOrder order = io.tapstate.runtime.engine.FrontierOrders.unpack(watermark.timestamp());
        if (!coveredSnapshotOrdinals.isEmpty() && order.seq() == SourceOrder.SNAPSHOT_SEQ
                && order.epoch() > releasedReplicaSnapshotEpoch) {
            if (coveredSnapshotOrdinals.contains(ordinal)) {
                coveredSnapshotBounds.put(ordinal, watermark);
                return releaseReplicaSnapshotBounds();
            }
            var edge = vertex.inbound().get(ordinal);
            if (edge.pathId().isEmpty() && !edge.carriesDepartures() && !edge.carriesTouches()) {
                replicaRootSnapshotBound = watermark;
            }
        }
        return bounds.advance(ordinal, watermark, this::offerBound) && releaseReplicaSnapshotBounds();
    }

    private boolean offerBound(Watermark watermark) {
        if (!snapshotBranches.isEmpty() && releasedReplicaSnapshotEpoch == 0
                && io.tapstate.runtime.engine.FrontierOrders.unpack(watermark.timestamp()).seq() == SourceOrder.SNAPSHOT_SEQ) {
            preparedBounds.put(snapshotAxes.chainOn(watermark.key()), watermark);
            return true;
        }
        if (replicaRootSnapshotBound != null && watermark.key() == replicaRootSnapshotBound.key()
                && watermark.timestamp() == replicaRootSnapshotBound.timestamp()) {
            heldReplicaRootBound = watermark;
            return true;
        }
        return tryEmit(watermark);
    }

    /** Keep the root owed if a stop occurs between durable acknowledgements of the covered tables. */
    private boolean releaseReplicaSnapshotBounds() {
        if (!snapshotBranches.isEmpty()) {
            if (releasedReplicaSnapshotEpoch != 0) return true;
            if (!replicaSnapshotGroupReady && !preparedBounds.keySet().containsAll(snapshotInputs)) return true;
            replicaSnapshotGroupReady = true;
            var iterator = preparedBounds.entrySet().iterator();
            while (iterator.hasNext()) {
                var entry = iterator.next();
                if (entry.getKey().equals(rootInput)) continue;
                if (!tryEmit(entry.getValue())) return false;
                iterator.remove();
            }
            var last = preparedBounds.get(rootInput);
            if (!tryEmit(last)) return false;
            releasedReplicaSnapshotEpoch = io.tapstate.runtime.engine.FrontierOrders.unpack(last.timestamp()).epoch();
            preparedBounds.clear();
            return true;
        }
        if (replicaRootSnapshotBound == null) return true;
        if (!bounds.release(this::offerBound)) return false;
        if (heldReplicaRootBound == null) return true;
        if (!replicaSnapshotGroupReady) {
            if (!coveredSnapshotBounds.keySet().containsAll(coveredSnapshotOrdinals)) return true;
            replicaSnapshotGroupReady = true;
        }
        var pending = coveredSnapshotBounds.entrySet().iterator();
        while (pending.hasNext()) {
            var child = pending.next();
            if (!bounds.advance(child.getKey(), child.getValue(), this::offerBound)) return false;
            if (!bounds.hasPassed(snapshotAxes.chainOn(child.getValue().key()),
                    io.tapstate.runtime.engine.FrontierOrders.unpack(child.getValue().timestamp()))) return true;
            pending.remove();
        }
        if (!tryEmit(heldReplicaRootBound)) return false;
        releasedReplicaSnapshotEpoch = io.tapstate.runtime.engine.FrontierOrders.unpack(heldReplicaRootBound.timestamp()).epoch();
        heldReplicaRootBound = null;
        replicaRootSnapshotBound = null;
        replicaSnapshotGroupReady = false;
        return true;
    }

    private void observeLookupSnapshots(int ordinal, Watermark watermark) {
        if (lookupSnapshots.isEmpty()) {
            return;
        }
        String chain = snapshotAxes.chainOn(watermark.key());
        SourceOrder through = io.tapstate.runtime.engine.FrontierOrders.unpack(watermark.timestamp());
        snapshotBounds.computeIfAbsent(ordinal, ignored -> new LinkedHashMap<>())
                .merge(chain, through, (previous, next) -> previous.compareTo(next) >= 0 ? previous : next);
        boolean changed = false;
        for (var entry : lookupSnapshots.entrySet()) {
            LookupSnapshot expected = entry.getValue();
            if (expected.ordinal() != ordinal || completedObjectLookups.contains(entry.getKey())) {
                continue;
            }
            Map<String, SourceOrder> observed = snapshotBounds.get(ordinal);
            if (expected.epochs().entrySet().stream().allMatch(e -> observed.containsKey(e.getKey())
                    && observed.get(e.getKey()).compareTo(SourceOrder.snapshotRow(e.getValue())) >= 0)) {
                completedObjectLookups.add(entry.getKey());
                changed = true;
            }
        }
        if (changed && snapshotWaiters == null) {
            snapshotWaiters = List.copyOf(waiting).iterator();
        }
    }

    private boolean settleSnapshotWaiters() {
        if (snapshotWaiters == null) {
            return true;
        }
        if (!flush()) {
            return false;
        }
        if (!flushingSnapshotBatch) {
            Map<Object, Touched> touched = new LinkedHashMap<>();
            int examined = 0;
            while (snapshotWaiters.hasNext() && examined++ < DrainFolding.MAX_KEYS_HELD) {
                Object key = snapshotWaiters.next();
                RootAssembly assembly = store.load(key);
                if (assembly == null) {
                    stopWaitingForReference(key);
                } else {
                    Touched document = new Touched(assembly, false);
                    document.ts = waitingTimestamps.getOrDefault(key, 0L);
                    touched.put(key, document);
                }
            }
            settle(touched);
            flushingSnapshotBatch = true;
        }
        if (!flush() || !sendWhatWindowsHaveRunOutOn()) {
            return false;
        }
        flushingSnapshotBatch = false;
        if (snapshotWaiters.hasNext()) {
            return false;
        }
        snapshotWaiters = null;
        return bounds == null || bounds.release(this::offerBound);
    }

    /**
     * Refuses to pass on a bound that arrived with no edge attached to it. Such a bound has already been
     * combined across every edge feeding this vertex, so sending it on would say "everything at or below
     * this has left here" — while the orphans held for a root that has not arrived, and the documents
     * touched but not yet rendered, sit below that value and have gone nowhere. The engine forwards it by
     * default, silently, which is why saying otherwise is explicit. What this vertex does promise is
     * worked out from the bounds arriving per edge and sent on its own.
     */
    @Override
    public boolean tryProcessWatermark(Watermark watermark) {
        return finishPreparedInput();
    }

    @Override
    public boolean saveToSnapshot() {
        return finishPreparedInput();
    }

    @Override
    public boolean completeEdge(int ordinal) {
        return finishPreparedInput();
    }

    private void awaitReplica(NestInbound edge, Envelope event) {
        if (relations != null) relations.await(edge.alias(), event);
        if (edge.pathId().isEmpty()) return;
        if (event.op() != Op.READ && !edge.carriesDepartures()) {
            for (var branch : snapshotBranches) {
                if (branch.lookup() == null && branch.edge().pathId().equals(edge.pathId())) {
                    replicaSnapshotRows.await(branch.ordinal(), event);
                }
            }
        }
        if (event.op() != Op.READ && coveredSnapshotOrdinals.contains(edge.ordinal())) {
            replicaSnapshotRows.await(edge.ordinal(), event);
        }
    }

    // The replica's applied position is continuous. Preflight only the prefix that this
    // drain can actually consume, never carrying proof across a flush or an epoch.
    private static final int REPLICA_AWAIT_EVENTS = 512;

    private int awaitChanges(NestInbound edge, Inbox inbox, Envelope first) {
        int count = 0;
        long bytes = 0;
        Envelope last = first;
        for (Object item : inbox) {
            if (!(item instanceof Envelope event) || (event.op() != Op.INSERT && event.op() != Op.UPDATE)
                    || !first.src().equals(event.src())
                    || event.position() == null || event.position().order().epoch() != first.position().order().epoch()
                    || event.position().order().seq() < last.position().order().seq()) break;
            long size = PayloadBytes.of(event);
            if (count > 0 && size > NestSnapshotBatch.MAX_BYTES - bytes) break;
            last = event;
            bytes += size;
            if (++count == REPLICA_AWAIT_EVENTS) break;
        }
        awaitReplica(edge, last);
        return count;
    }

    private void handle(NestInbound edge, Object item, Map<Object, Touched> touched) {
        handle(edge, item, touched, false);
    }

    private void handle(NestInbound edge, Object item, Map<Object, Touched> touched, boolean checked) {
        // Asked of the item rather than of the edge, because two edges bring it. One is the edge from the
        // vertex filing the rows this document itself points at; the other is an ordinary cascade, carrying
        // word that a row some level beneath points at was edited, climbing with that level's own changes.
        // The ordinal says which level it came from and says nothing about which of the two it is.
        if (item instanceof SettledPositions settled) {
            SettledPositions.fold(settledAhead, settled.positions());
            return;
        }
        if (item instanceof NestTouch word) {
            if ((word.onlyIfWaiting() || word.firstFiling()) && !waiting.contains(word.key())) {
                Touched inDrain = touched.get(word.key());
                if (inDrain == null && recentReferenceStates.get(word.key()) != null) {
                    if (word.firstFiling() && word.last()) {
                        SettledPositions.fold(settledAhead, word.positions());
                    }
                    return;
                }
                RootAssembly assembly = inDrain != null ? inDrain.assembly
                        : prefetchedRoots.containsKey(word.key()) ? prefetchedRoots.remove(word.key())
                                : store.load(word.key());
                if (assembly == null) {
                    rememberReferenceState(word.key(), ReferenceState.ABSENT);
                }
                if (assembly == null || !assembly.mayNeedReferenceUpdate()
                        || !assembly.needsReferenceUpdate(slots, referencesFor(assembly))) {
                    if (word.firstFiling() && word.last()) {
                        SettledPositions.fold(settledAhead, word.positions());
                    }
                    return;
                }
                if (inDrain == null) {
                    touched.put(word.key(), new Touched(assembly, false));
                }
            }
            // The durable absence set above distinguishes a real completion from a queued first filing
            // already reflected in the emitted document. An ordinary later edit always redraws it.
            // Nothing here changes - what the document should now show is read out of that row's own
            // namespace when it is drawn - so all this does is put the document in the drain, which is
            // what gets it drawn and sent again.
            Touched document = touched(word.key(), touched);
            document.ts = Math.max(document.ts, word.ts());
            Map<String, ChainPosition> positions = word.positions();
            if (word.onlyIfWaiting() && bounds != null) {
                // A delayed registration can name an already-emitted version of a root that now waits
                // for a different row. Keep the wake, but do not turn its passed positions into new holds.
                positions = new LinkedHashMap<>(positions);
                positions.entrySet().removeIf(entry -> bounds.hasPassed(entry.getKey(), entry.getValue().order()));
            }
            if (!document.assembly.absorb(positions, word.last()) && word.last()) {
                SettledPositions.fold(settledAhead, positions);
            }
            return;
        }
        if (edge.isCascade()) {
            KeyedElement arrived = (KeyedElement) item;
            var change = arrived.element();
            for (var branch : snapshotBranches) {
                if (branch.lookup() == null && branch.edge().pathId().equals(change.ref().pathId())) {
                    replicaSnapshotRows.awaitCascade(branch.ordinal(), change.positions());
                }
            }
            settle(arrived.key(), touched, change, arrived.ts(), -1);
            return;
        }
        boolean rootDeparture = item instanceof Tuple2<?, ?>;
        Envelope event = item instanceof Tuple2<?, ?> departure ? (Envelope) departure.f1() : (Envelope) item;
        if (!checked) awaitReplica(edge, event);
        NestKeys.requireBeforeImageWhereKeysAreTracked(edge, event, vertex.trackedColumns(edge));
        Map<String, Object> row = NestKeys.rowOf(event);
        SourceOrder order = NestKeys.orderOf(event);
        if (edge.pathId().isEmpty()) {
            handleRoot(edge, rootDeparture || edge.carriesDepartures(), event, row, order, touched);
            return;
        }
        ElementRef ref = new ElementRef(edge.pathId(), null,
                NestKeys.valuesOf(row, edge.elementKey(), vertex.mapName()), null);
        Map<String, Object> was = NestKeys.replacedRow(edge, event);
        ElementRef from = was == null ? null
                : new ElementRef(edge.pathId(), null, NestKeys.valuesOf(was, edge.elementKey(), vertex.mapName()), null);
        List<Object> joining = NestKeys.stateKeyOf(row, edge.keyFields(), vertex.mapName(), event.src(), "parent link");
        List<Object> leaving = was == null ? null : NestKeys.stateKeyOf(was, edge.keyFields(), vertex.mapName(), event.src(), "parent link");
        boolean departed = leaving != null && !leaving.equals(joining);
        // Which document this copy is about is the key it was routed on, not the key its row now names. The
        // departure copy was sent here by what the row is leaving, so that is the document this instance
        // holds and the only one it may touch.
        List<Object> key = edge.carriesDepartures() ? leaving : joining;
        if (edge.carriesDepartures() && !departed) {
            // Leaving nowhere: this copy landed beside its twin, which has the row in hand already.
            return;
        }
        boolean first = !touched.containsKey(key);
        Touched document = touched(key, touched);
        document.ts = event.ts();
        document.inputBytes = Math.max(0, document.inputBytes) + PayloadBytes.of(event);
        if (edge.carriesDepartures()) {
            document.assembly.departTrackedLeaf(new NestElement(ref, null, order, event.positions(), from, true));
        } else {
            // The old slot belongs to the old root on a cross-root move. A same-root rekey can move it here.
            var arrival = new NestElement(ref, NestKeys.isDeletion(event) ? null : row, order,
                    event.positions(), departed ? null : from);
            document.assembly.checkLocalOwner(localKeys.get(edge.pathId()), arrival, event.before());
            boolean changed = edge.tracksKeyChanges()
                    ? document.assembly.takeTrackedLeaf(arrival) : document.assembly.take(arrival);
            if (first && !changed && !arrival.moves() && confirmedReplay(arrival.positions())) {
                touched.remove(key);
                return;
            }
        }
        refuseTooManyLeafDepartures(key, document.assembly, touched);
    }

    // A persisted assembly can precede the target receipt. Consult the durable floor only
    // after the ordering check rejected a replay, never for an ordinary new row.
    private boolean confirmedReplay(Map<String, ChainPosition> positions) {
        return replicaSnapshotRows != null && confirmedPositions(positions);
    }

    private boolean confirmedPositions(Map<String, ChainPosition> positions) {
        if (positions.isEmpty()) return false;
        for (var entry : positions.entrySet()) {
            var order = entry.getValue().order();
            if (order.seq() < 0 || floor.of(entry.getKey()).filter(resume -> order.compareTo(resume) < 0).isEmpty()) {
                return false;
            }
        }
        SettledPositions.fold(settledAhead, positions);
        return true;
    }

    /**
     * Applies one root row: the document it names becomes what the row says, or is removed where the row is
     * a deletion - and where the row has changed the very key it is filed under, the document changes
     * identity and the whole tree goes with it.
     *
     * <p>That last case is the one thing the root has that an element does not: the key a document is filed
     * under is read off the root row, so editing it ends one document and starts another. Both halves arrive
     * here, the ordinary edge keyed by where the row now is and its twin keyed by where it was, so the
     * instance holding each side does its own half and neither reaches across.
     */
    private void handleRoot(NestInbound edge, boolean departure, Envelope event, Map<String, Object> row, SourceOrder order,
            Map<Object, Touched> touched) {
        List<Object> key = NestKeys.stateKeyOf(row, vertex.partitionKey(), vertex.mapName(), event.src(), "root identity");
        requireTrackedRootMove(edge, event, key);
        Map<String, Object> was = NestKeys.replacedRow(edge, event);
        List<Object> leaving = was == null ? null : NestKeys.stateKeyOf(was, vertex.partitionKey(), vertex.mapName(), event.src(), "root identity");
        boolean movedKey = leaving != null && !leaving.equals(key);
        if (departure) {
            if (movedKey) {
                departRoot(leaving, key, order, event, touched);
            }
            return;
        }
        boolean first = !touched.containsKey(key);
        Touched document = movedKey ? movedRoot(key, event, order, touched) : touched(key, touched);
        if (document == null) return;
        if (first && !movedKey && event.op() == Op.UPDATE
                && (document.assembly.rootSentAt(order) || document.assembly.rootHasPassed(order))
                && confirmedReplay(event.positions())) {
            touched.remove(key);
            return;
        }
        document.inputBytes = Math.max(document.inputBytes, PayloadBytes.of(event));
        document.ts = event.ts();
        if (NestKeys.isDeletion(event)) {
            if (initialOutputs != null && !document.rootDeleted) {
                var retained = document.assembly.rootDeletion();
                var legacy = document.assembly.pendingDelete();
                var prior = retained != null && retained.previous().outputs().values().stream().anyMatch(NestOutputHistory.Last::visible)
                        ? retained.coverage() : legacy != null && !legacy.before().isEmpty() ? legacy.covered() : null;
                if (prior != null && !document.assembly.rootDeletedAt(order) && !document.assembly.rootHasPassed(order)) {
                    // Recapture can assign a different sequence to the same unconfirmed deletion.
                    if (prior.equals(deleted.get(key))) {
                        if (first) touched.remove(key);
                        SettledPositions.fold(settledAhead, event.positions());
                        return;
                    }
                    if (!confirmedPositions(prior)) throw RootMoveAcks.unconfirmed(vertex);
                }
                if ((document.assembly.rootDeletedAt(order) || document.assembly.rootHasPassed(order))
                        && confirmedPositions(event.positions())) {
                    if (first) touched.remove(key);
                    return;
                }
                if (document.assembly.rootHasPassed(order)) throw RootMoveAcks.unconfirmed(vertex);
            }
            handleRootDelete(key, document, event.positions(), order);
            return;
        }
        boolean previouslySent = movedKey && document.assembly.rootSentAt(order);
        boolean discover = replicaSnapshotRows != null && snapshotBranches.isEmpty() && event.op() != Op.READ
                && (movedKey ? !previouslySent : !document.assembly.rootPresent());
        document.assembly.applyRoot(row, order, event.positions());
        if (discover && document.assembly.rootPresent()) {
            var observed = replicaSnapshotRows.read(List.of(event)).orElseThrow();
            for (var child : observed) {
                var inbound = vertex.inbound().get(child.inboundOrdinal());
                if (key.equals(NestKeys.valuesOf(child.row().after(), inbound.keyFields()))) handle(inbound, child.row(), touched);
            }
        }
        if (!movedKey || parking == null) return;
        // The half that has never seen this document before. What it was is somewhere both halves can
        // reach, addressed by the key that arrived - which is the only thing this side knows.
        ParkedSubtree.At at = ParkedSubtree.At.ofRoot(key);
        if (previouslySent) document.assembly.coverRootReplay(event.positions());
        var move = moveIdentity(document, leaving, key, order);
        if (!collect(key, document.assembly, at, move) && !previouslySent) {
            owed.putIfAbsent(at, new Owed(key, document.ts, clock.millis(), event.positions(), move));
        }
    }

    private void requireTrackedRootMove(NestInbound edge, Envelope event, List<Object> key) {
        if (initialOutputs == null || edge.tracksKeyChanges() || event.op() != Op.UPDATE) return;
        // A business-key edit can use local history. A structural move needs the old owner's ticket.
        NestKeys.requireEarlierColumns(edge, event, vertex.partitionKey());
        if (!key.equals(NestKeys.stateKeyOf(event.before(), vertex.partitionKey(), vertex.mapName(),
                event.src(), "root identity"))) throw RootMoveAcks.unconfirmed(vertex);
    }

    private void handleRootDelete(List<Object> key, Touched document, Map<String, ChainPosition> positions, SourceOrder order) {
        if (document.assembly.deleteRoot(order, positions)) {
            document.deleteInput = positions;
            document.rootDeleted = true;
        } else if (initialOutputs == null) {
            document.rootDeleted = true;
        } else if (!belowReplayFloor(positions)) {
            if (document.rootDeleted && positions.equals(document.deleteInput)) return;
            var deletion = document.assembly.rootDeletion();
            if (!document.assembly.rootDeletedAt(order) || deletion == null
                    || positions.isEmpty() || !deletion.input().equals(positions)
                    || !key.equals(deletion.root())
                    || !deletion.coverage().entrySet().containsAll(positions.entrySet())
                    || !deletion.previous().outputs().keySet().equals(initialOutputs.outputs().keySet())) {
                throw unprovenRootDelete();
            }
            document.rootDeleted = true;
            document.replayDelete = true;
        }
    }

    /** Move the target history and confirmation obligation. Children still name their original parent. */
    private void departRoot(List<Object> leaving, List<Object> arriving, SourceOrder order,
            Envelope event, Map<Object, Touched> touched) {
        if (parking == null) {
            return;
        }
        Touched document = movedRoot(leaving, event, order, touched);
        if (document == null) return;
        document.ts = event.ts();
        if (document.assembly.rootDeletedAt(order)) {
            // Children that arrived after this deletion belong to a future reuse of the old key.
            document.assembly.coverRootReplay(event.positions());
        } else {
            var move = moveIdentity(document, leaving, arriving, order);
            var transfer = move == null ? null : new ParkedSubtree.Transfer(move, history(document.assembly));
            hand(ParkedSubtree.At.ofRoot(arriving), document.assembly.pendingRootMove(), event.positions(), transfer);
            document.assembly.rootMoveHandedOver();
            if (transfer != null) document.assembly.outputHistory(initialOutputs);
            document.assembly.deleteRoot(order, event.positions());
        }
        document.rootDeleted = true;
        document.rootDeparture = true;
        document.deleteInput = event.positions();
    }

    private ParkedSubtree.Move moveIdentity(Touched document, List<Object> from, List<Object> to, SourceOrder order) {
        if (initialOutputs == null) return null;
        if (document.moveTicket == null) throw RootMoveAcks.unconfirmed(vertex);
        return new ParkedSubtree.Move(from, to, order, document.moveTicket);
    }

    /**
     * Applies one change to one document, handing a subtree over or collecting one where the change is half
     * of a move.
     *
     * <p>The half that stays behind reads the subtree out and parks it: those rows arrived long ago and
     * nothing will send them again, so leaving them to be dropped with the element loses them silently. The
     * half that arrives looks for one that was parked. Neither half knows whether the other is in the same
     * document, the same drain, or even the same member - they are routed by two different keys - so each
     * does its own side and the parking area is where they meet.
     *
     * <p>Order between the two does not matter for what is parked: an arrival that finds nothing simply
     * finds nothing, and the subtree it is owed is collected when it is looked for again.
     */
    private void settle(Object key, Map<Object, Touched> touched, NestElement change, long ts, long inputBytes) {
        boolean first = !touched.containsKey(key);
        Touched document = touched(key, touched);
        document.ts = ts;
        if (inputBytes >= 0) document.inputBytes = Math.max(0, document.inputBytes) + inputBytes;
        RootAssembly assembly = document.assembly;
        if (parking != null && change.departure() && assembly.holdsSubtreeAt(change.movedFrom())) {
            // Published before the document gives it up. Detaching first and then failing to park stores a
            // document without rows that reached nowhere else, and the replay that would move them again
            // resumes above the change that moved them - so nothing looks for them ever again. A failure
            // here costs a retry that parks the same rows twice, which their identities make harmless.
            // The handover carries compact keys. Only the receiving root needs the descendant images.
            hand(ParkedSubtree.At.of(change), assembly.subtreeAt(change.movedFrom()), change.positions(), null);
            assembly.detachSubtree(change.movedFrom());
            return;
        }
        assembly.checkLocalOwner(localKeys.get(change.ref().pathId()), change, null);
        boolean changed = assembly.take(change);
        if (first && !changed && !change.departed() && !change.moves() && confirmedReplay(change.positions())) {
            touched.remove(key);
            return;
        }
        if (parking == null || !change.departed() || change.deletion()) {
            return;
        }
        // Only where something really was sent to the key it came from. Every other change knowing its old
        // address is an element renamed inside the document it never left, and waiting for a hand-over after
        // each of those is waiting for something that is never coming, once per change, for as long as the
        // pipeline runs.
        ParkedSubtree.At at = ParkedSubtree.At.of(change);
        if (!collect(key, assembly, at, null)) {
            owed.put(at, new Owed(key, document.ts, clock.millis(), change.positions(), null));
        }
    }

    /**
     * Leaves a subtree where the document gaining the element can be given it, and keeps the frontier below
     * the change that started the move until it has landed.
     *
     * <p>The bound is the whole reason a hand-over is not free. Those rows are in no document while they sit
     * here: the one that had them has let them go and the one that will have them has not taken them. Let
     * the frontier past the change that moved them and a restart resumes above it, so nothing replays the
     * move, nothing collects what is parked, and the subtree is gone from both documents with the pipeline
     * running and no error anywhere.
     */
    private void hand(ParkedSubtree.At at, List<NestElement> subtree, Map<String, ChainPosition> since,
            ParkedSubtree.Transfer transfer) {
        if (relations != null && !at.pathId().isEmpty()) subtree = subtree.stream().map(relations::select).toList();
        if (subtree.isEmpty() && !at.pathId().isEmpty()) {
            return;
        }
        ParkedSubtree held = parking.load(at);
        if (held != null && (transfer != null || held.transfer() != null)) {
            // Explicit-key root handovers are bound to the original execution's handover ticket.
            // A crash mid-handover is fenced by the source key-move recovery window; rejecting
            // any mismatched ticket here prevents a restarted dispatcher from silently claiming
            // an interrupted output-history transfer.
            if (transfer == null || !transfer.equals(held.transfer())) throw RootMoveAcks.unconfirmed(vertex);
            return;
        }
        Held outstanding = handedOver.get(at);
        long parked = (outstanding == null ? 0L : outstanding.changes()) + subtree.size();
        if (parked > parkingLimit) {
            throw new TapstateException(NestError.MIGRATION_PARKING_LIMIT_EXCEEDED,
                    Map.of("address", NestStateKeys.nameOf(at), "changes", parked, "limit", parkingLimit),
                    null);
        }
        int size = (int) Math.min(Integer.MAX_VALUE, migrationBatch);
        List<NestElement> first = held == null ? null : held.changes();
        int cursor = 0;
        if (first == null) {
            first = List.copyOf(subtree.subList(0, Math.min(size, subtree.size())));
            cursor = first.size();
        }
        int pieces = held == null ? 0 : held.batches();
        while (cursor < subtree.size()) {
            int take = Math.min(size, subtree.size() - cursor);
            parking.save(at.piece(++pieces), new ParkedSubtree(subtree.subList(cursor, cursor + take)));
            cursor += take;
        }
        // The entry naming the rest is written last, and it is the only one anyone looks for. A failure part
        // way through therefore leaves pieces nobody reads rather than an address promising pieces that are
        // not there - and the change that started the move is replayed, because the frontier is held below
        // it until it lands, so they are written again.
        parking.save(at, new ParkedSubtree(first, pieces, transfer), held == null);
        // Kept from the first hand-over onto this address rather than reset by a later one: what the frontier
        // must stay below is the earliest change still in flight, and how long this has been outstanding is
        // measured from when it started rather than from the last thing added to it.
        handedOver.put(at, outstanding == null
                ? new Held(since, clock.millis(), pieces, parked)
                : new Held(outstanding.since(), outstanding.parkedAt(), pieces, parked));
    }

    /**
     * Takes whatever was parked for this element into the document that now holds it, and lets go of the
     * entry. Applied in the order it was handed over, so a parent is placed before its children.
     *
     * <p><b>The document is stored before the parking area is let go of.</b> Both are writes to a durable
     * plane, and between them the rows exist in exactly one place; done the other way round, that one place
     * is the one being emptied, and a failure in the gap loses them with the state consistent and nothing
     * anywhere to say a hand-over was ever owed.
     */
    private boolean collect(Object key, RootAssembly assembly, ParkedSubtree.At at, ParkedSubtree.Move move) {
        ParkedSubtree waiting = parking.load(at);
        if (waiting == null) {
            return false;
        }
        takeIn(assembly, at, waiting, move);
        if (relations != null) assembly.compact(relations);
        store.save(key, assembly);
        letGoOf(at, waiting.batches());
        handedOver.remove(at);
        owed.remove(at);
        return true;
    }

    private static void acceptTransfer(RootAssembly assembly, ParkedSubtree.At at, ParkedSubtree part) {
        if (at.pathId().isEmpty()) {
            // Folded child positions must reach the sink on the replacement document, never as
            // an early settlement. New members are selected independently using the new key.
            for (var held : part.changes()) assembly.absorb(held.positions(), !held.departure());
        } else {
            part.changes().forEach(assembly::takeTrackedLeaf);
        }
    }

    /** Applies a hand-over, whichever pieces it was written in, in the order they were written. */
    private void takeIn(RootAssembly assembly, ParkedSubtree.At at, ParkedSubtree waiting, ParkedSubtree.Move move) {
        var transfer = waiting.transfer();
        if (move != null || transfer != null) {
            // Ticket equality is intentional: only the originating execution may claim a parked
            // output-history transfer; interrupted handovers fail closed through recovery windows.
            if (move == null || transfer == null || !move.equals(transfer.move())
                    || !assembly.hasRootAt(move.order())
                    || !history(assembly).outputs().keySet().equals(transfer.history().outputs().keySet())) {
                throw RootMoveAcks.unconfirmed(vertex);
            }
            if (!assembly.rootSentAt(move.order())) assembly.outputHistory(transfer.history());
        }
        acceptTransfer(assembly, at, waiting);
        for (int piece = 1; piece <= waiting.batches(); piece++) {
            ParkedSubtree more = parking.load(at.piece(piece));
            if (move != null && more == null) throw RootMoveAcks.unconfirmed(vertex);
            if (more != null) acceptTransfer(assembly, at, more);
        }
    }

    /**
     * Drops a hand-over, its own entry last. Dropped first, a failure in the gap would strand every piece
     * behind it: the entry naming them is the only thing that says they exist.
     */
    private void letGoOf(ParkedSubtree.At at, int pieces) {
        for (int piece = pieces; piece >= 1; piece--) {
            parking.remove(at.piece(piece));
        }
        parking.remove(at);
    }

    /**
     * Looks again for the hand-overs this vertex is owed and had not been given when the element arrived.
     *
     * <p>The two halves of a move are routed by different keys and may be worked by different members, so
     * which of them runs first is not something either can decide. The arriving half looking once is enough
     * only when the other has already been through; otherwise the rows sit parked and the document that
     * should have them never asks again.
     *
     * <p>Run wherever the windows are swept, and for the same reason: nothing about a hand-over landing
     * produces an event of its own, so it has to travel on somebody else's. A vertex that is never idle
     * still drains, and one fed nothing but bounds still gets those.
     */
    private void collectWhatIsOwed() {
        if (parking == null || owed.isEmpty()) {
            return;
        }
        Map<Object, Touched> landed = new LinkedHashMap<>();
        Map<ParkedSubtree.At, Integer> taken = new LinkedHashMap<>();
        long now = clock.millis();
        Iterator<Map.Entry<ParkedSubtree.At, Owed>> pending = owed.entrySet().iterator();
        while (pending.hasNext()) {
            Map.Entry<ParkedSubtree.At, Owed> entry = pending.next();
            ParkedSubtree waiting = parking.load(entry.getKey());
            Object key = entry.getValue().key();
            if (waiting == null) {
                // Nothing has been parked for this document yet. Waiting is right until it stops being: the
                // half that would complete it may never be worked at all, and a document held for something
                // that is not coming is one nothing ever sends - the same silence holding it back was for.
                if (now - entry.getValue().awaitedSince() >= migrationProtection) {
                    if (awaitingRoot.containsKey(entry.getKey())) throw RootMoveAcks.unconfirmed(vertex);
                    RootAssembly asItStands = store.load(key);
                    if (asItStands != null) {
                        Touched document = landed.computeIfAbsent(key,
                                ignored -> new Touched(asItStands, false));
                        document.ts = Math.max(document.ts, entry.getValue().ts());
                    }
                    pending.remove();
                }
                continue;
            }
            // One document may be owed several hand-overs at once, and a store answers a second read with
            // its own copy - so they are taken into one state here rather than each into a fresh read, where
            // the last write would drop what the others had applied.
            Touched document = landed.get(key);
            if (document == null) {
                RootAssembly assembly = store.load(key);
                if (assembly == null) {
                    continue;
                }
                document = new Touched(assembly, false);
                landed.put(key, document);
            }
            document.ts = Math.max(document.ts, entry.getValue().ts());
            takeIn(document.assembly, entry.getKey(), waiting, entry.getValue().move());
            taken.put(entry.getKey(), waiting.batches());
            handedOver.remove(entry.getKey());
            pending.remove();
        }
        // Sent, not merely stored. A document that gained rows this way changed after it had already gone
        // out, and nothing else is due for that key - so without a send of its own the sink keeps the
        // version without them for good, with the state correct, every reading healthy and no error counted.
        // The hold on the frontier is let go of in the same breath, so a restart resumes above the change
        // and nothing replays it either.
        if (!landed.isEmpty()) {
            settle(landed);
        }
        // Only once the documents holding those rows have been stored, for the reason collect gives: between
        // the two writes the rows exist in one place, and it must not be the one being emptied.
        taken.forEach((address, pieces) -> {
            letGoOf(address, pieces);
            var ticket = awaitingRoot.remove(address);
            if (ticket != null) RootMoveAcks.acknowledge(member, vertex, ticket, false);
        });
    }

    /**
     * Fetches the rows every document in this drain points at, one reach per namespace for all of them at
     * once. Gathered across the whole drain rather than per document: the documents of one drain overlap in
     * what they point at far more often than not - that is what a reference is - so a shared batch asks for
     * each row once where a batch per document would ask for a popular one as many times as it appeared.
     *
     * <p>A tree that points at nothing does none of this and reaches for nothing, which is what keeps the
     * cost of the direction that already existed exactly where it was.
     */
    private Map<String, Map<Object, Map<String, Object>>> resolveReferences(Map<Object, Touched> touched) {
        return resolveReferences(touched.values(), document -> document.assembly);
    }

    private <T> Map<String, Map<Object, Map<String, Object>>> resolveReferences(Collection<T> roots,
            Function<T, RootAssembly> assemblyOf) {
        if (referenced.isEmpty()) {
            return Map.of();
        }
        Map<String, Set<List<Object>>> needed = new LinkedHashMap<>();
        for (T root : roots) {
            RootAssembly assembly = assemblyOf.apply(root);
            if (assembly == null) continue;
            assembly.referencesNeeded(slots).forEach((namespace, keys) ->
                    needed.computeIfAbsent(namespace, name -> new LinkedHashSet<>()).addAll(keys));
        }
        var resolved = new LinkedHashMap<String, Map<Object, Map<String, Object>>>();
        var groups = new LinkedHashMap<Object, ReferenceReads>();
        needed.forEach((namespace, keys) -> {
            var reader = replicaLookups.get(namespace);
            if (reader instanceof NestBinding.SharedLookup) {
                var selected = referenced.get(namespace).loadAll(new LinkedHashSet<>(keys));
                resolved.put(namespace, resolveSelections(reader, selected, groups));
            } else {
                resolved.put(namespace, readReferences(namespace, new LinkedHashSet<>(keys)));
            }
        });
        groups.values().forEach(ReferenceReads::resolve);
        return resolved;
    }

    // Different relation keys may select one physical row. Share its read, then
    // check each path independently against the row returned by the replica.
    private Map<Object, Map<String, Object>> resolveSelections(NestBinding.ReplicaLookup replica,
            Map<Object, Map<String, Object>> selected, Map<Object, ReferenceReads> groups) {
        if (!(replica instanceof NestBinding.SharedLookup reader)) return replica.read(selected);
        var result = new LinkedHashMap<Object, Map<String, Object>>();
        ReferenceReads group = null;
        for (var entry : selected.entrySet()) {
            if (entry.getValue().isEmpty()) {
                result.put(entry.getKey(), Map.of());
                continue;
            }
            if (group == null) group = groups.computeIfAbsent(reader.readScope(), ignored -> new ReferenceReads(reader));
            group.add(reader, entry.getKey(), entry.getValue(), result);
        }
        return result;
    }

    private static final class ReferenceReads {
        private final NestBinding.SharedLookup table;
        private final Map<Object, Map<String, Object>> missing = new LinkedHashMap<>();
        private final List<java.util.function.Consumer<Map<Object, Map<String, Object>>>> consumers = new ArrayList<>();

        ReferenceReads(NestBinding.SharedLookup table) { this.table = table; }

        void add(NestBinding.SharedLookup reader, Object key, Map<String, Object> selection,
                Map<Object, Map<String, Object>> result) {
            var id = reader.identity(selection);
            missing.computeIfAbsent(id, ignored -> NestReplicaKeys.sharedRequest(selection));
            consumers.add(found -> {
                var physical = found.get(id);
                var row = physical == null ? null : NestReplicaKeys.logicalKeys(physical, selection, false);
                result.put(key, row != null && reader.matches(key, row) ? row : Map.of());
            });
        }

        void resolve() {
            var found = table.readPhysical(missing);
            consumers.forEach(consumer -> consumer.accept(found));
        }
    }

    private Map<String, Map<Object, Map<String, Object>>> referencesFor(RootAssembly assembly) {
        loadRows(List.of(assembly));
        resolveChildren(assembly);
        return resolveReferences(List.of(assembly), Function.identity());
    }

    /**
     * Reads the lookup owner's selection before asking the replica for the selected business rows.
     */
    private Map<Object, Map<String, Object>> readReferences(String namespace, Collection<Object> keys) {
        NestStore<Map<String, Object>> store = referenced.get(namespace);
        if (store == null) {
            throw new IllegalStateException(
                    "a slot points at " + namespace + ", which this vertex was given no store for");
        }
        var selected = store.loadAll(keys);
        var replica = replicaLookups.get(namespace);
        return replica == null ? selected : replica.read(selected);
    }

    /**
     * Stores every document this drain touched and emits each one once, in the state it now stands in.
     *
     * <p>A document goes out as a whole row and is applied by upserting it on its key, which is what makes
     * a resend harmless and lets any idempotent sink take it unchanged. It is deliberately not sent as a
     * change: there is no before image to offer - the elements that moved came from other rows entirely -
     * and a sink handed a change with no before image matches nothing, so it writes nothing and reports
     * nothing wrong.
     *
     * <p>A document going out is also what releases the changes it carried, and it goes out saying which
     * chains it drew on and how far - the only thing that ever leaves here, so a sink that is told nothing
     * can never ack a chain that ran through a nest. A deleted root's key row says the same of the deletion
     * alone: it carries no element, so an element absorbed alongside that deletion has still been shown to
     * nobody and goes on holding the frontier back. The state is stored after that, so what is written down
     * is what is still owed rather than what has just been paid.
     */
    private void settle(Map<Object, Touched> touched) {
        settle(touched, false, false);
    }

    private void settle(Map<Object, Touched> touched, boolean allowMissingReferences, boolean allowMissingObjects) {
        settle(touched, allowMissingReferences, allowMissingObjects, null);
    }

    private void settle(Map<Object, Touched> touched, boolean allowMissingReferences, boolean allowMissingObjects,
            Map<String, Map<Object, Map<String, Object>>> snapshots) {
        settle(touched, allowMissingReferences, allowMissingObjects, snapshots, false);
    }

    private void settle(Map<Object, Touched> touched, boolean allowMissingReferences, boolean allowMissingObjects,
            Map<String, Map<Object, Map<String, Object>>> snapshots, boolean ownedSnapshot) {
        settle(touched, allowMissingReferences, allowMissingObjects, snapshots, ownedSnapshot, false);
    }

    private void settle(Map<Object, Touched> touched, boolean allowMissingReferences, boolean allowMissingObjects,
            Map<String, Map<Object, Map<String, Object>>> snapshots, boolean ownedSnapshot, boolean batchLeaf) {
        settle(touched, allowMissingReferences, allowMissingObjects, snapshots, batchLeaf, new RootWrites(ownedSnapshot));
    }

    private void settle(Map<Object, Touched> touched, boolean allowMissingReferences, boolean allowMissingObjects,
            Map<String, Map<Object, Map<String, Object>>> snapshots, boolean batchLeaf, RootWrites writes) {
        if (observation.get() == null || touched.isEmpty()) {
            settleRoots(touched, allowMissingReferences, allowMissingObjects, snapshots, batchLeaf, writes);
            return;
        }
        long started = System.nanoTime();
        long priorOutputStages = outputStageNanos;
        boolean settled = false;
        try {
            settleRoots(touched, allowMissingReferences, allowMissingObjects, snapshots, batchLeaf, writes);
            settled = true;
        } finally {
            recordAssembly(started, priorOutputStages, settled);
        }
    }

    private void recordAssembly(long started, long priorOutputStages, boolean succeeded) {
        // Fused transforms publish their own durations, so exclude their work from the assembly time.
        observation.get().recordWork(System.nanoTime() - started - (outputStageNanos - priorOutputStages), succeeded, 0);
    }

    private void settleRoots(Map<Object, Touched> touched, boolean allowMissingReferences, boolean allowMissingObjects,
            Map<String, Map<Object, Map<String, Object>>> snapshots, boolean batchLeaf, RootWrites writes) {
        Map<String, Map<Object, Map<String, Object>>> resolved;
        if (relations != null) {
            resolved = replicaBatches.readBatch(member, () -> {
                if (!loadRowsWithinBudget(touched.values().stream().map(document -> document.assembly).toList()))
                    return null;
                return snapshots == null ? resolveReferences(touched) : snapshots;
            });
            if (resolved == null) {
                if (touched.size() <= 1) throw new TapstateException(
                        io.tapstate.spi.store.IoError.DOCUMENT_TOO_LARGE, Map.of("id", vertex.mapName()), null);
                var first = new LinkedHashMap<Object, Touched>();
                var rest = new LinkedHashMap<Object, Touched>();
                int half = touched.size() / 2;
                touched.forEach((key, document) -> (first.size() < half ? first : rest).put(key, document));
                settleRoots(first, allowMissingReferences, allowMissingObjects, snapshots, batchLeaf, writes);
                settleRoots(rest, allowMissingReferences, allowMissingObjects, snapshots, batchLeaf, writes);
                return;
            }
        } else {
            if (replicaSnapshotRows != null)
                resolveChildren(touched.values().stream().map(document -> document.assembly).toList(), null, false);
            resolved = snapshots == null ? resolveReferences(touched) : snapshots;
        }
        touched.forEach((key, document) -> {
            document.emissionBytes = -1;
            document.snapshotOutput = null;
            recentReferenceStates.remove(key);
            if (document.assembly.awaitingRootChange()) {
                // A later root event is in the original stream. Hold this input until that
                // event supplies the new root or withdraws the old one, even after restart.
                waitingPositions.put(key, document.assembly.lowestUnsentByChain());
            } else {
                document.assembly.reconcileMissingObjects(slots);
                document.assembly.render(slots, resolved, String.valueOf(key), store::folded).ifPresentOrElse(
                    rendered -> settleRendered(key, document, rendered, resolved,
                            allowMissingReferences, allowMissingObjects, writes),
                    () -> settleDeleted(key, document));
            }
            compactChildren(document);
            if (batchLeaf && document.assembly.tombstones() <= tombstoneLimit) {
                rootBatch.add(key, document.assembly);
                weighStoredRoot(key, document);
            } else if (writes.canGroup(key, document)) {
                writes.add(key, document);
            } else {
                writes.flush();
                if (batchLeaf) rootBatch.flush();
                saveRoot(key, document);
                weighStoredRoot(key, document);
                if (document.snapshotOutput != null) outgoing.add(document.snapshotOutput);
            }
        });
        writes.flush();
        for (var document : touched.values()) {
            if (document.handover != null) {
                RootMoveAcks.acknowledge(member, vertex, document.handover, document.leaving);
                document.handover = null;
            }
        }
    }

    private void resolveChildren(RootAssembly assembly) {
        resolveChildren(List.of(assembly), null, false);
    }

    private void resolveChildren(Collection<RootAssembly> roots, ElementRef subtree, boolean transferring) {
        if (relations != null || replicaSnapshotRows == null || roots.isEmpty()) return;
        for (var branch : snapshotBranches) {
            if (branch.lookup() == null) {
                RootAssembly.resolveChildren(roots, branch.edge(), replicaSnapshotRows, subtree, transferring);
            }
        }
        for (var ordinal : coveredSnapshotOrdinals) {
            RootAssembly.resolveChildren(roots, vertex.inbound().get(ordinal), replicaSnapshotRows, subtree, transferring);
        }
    }

    private void compactChildren(Touched document) {
        if (relations != null) {
            document.assembly.compact(relations);
            document.encoded = null;
            return;
        }
        if (coveredSnapshotOrdinals.isEmpty() && snapshotBranches.isEmpty()) return;
        for (var branch : snapshotBranches) {
            if (branch.lookup() == null) {
                document.assembly.compactChildren(branch.edge(), replicaSnapshotRows.rowKey(branch.ordinal()),
                        retainedChildKeys.get(branch.ordinal()));
            }
        }
        for (var ordinal : coveredSnapshotOrdinals) {
            document.assembly.compactChildren(vertex.inbound().get(ordinal), replicaSnapshotRows.rowKey(ordinal));
        }
        document.encoded = null;
    }

    private void settleRendered(Object key, Touched document, Map<String, Object> rendered,
            Map<String, Map<Object, Map<String, Object>>> resolved,
            boolean allowMissingReferences, boolean allowMissingObjects, RootWrites writes) {
        deleted.remove(key);
        Envelope emission = outputDocument(document.ts, outputStream, document.assembly, slots, rendered);
        // Waiting roots still replace independent state, without releasing their positions.
        writes.weigh(document, emission);
        if (isOwedAHandOver(key)) return;
        if (!allowMissingReferences && waitsForOutputReferences(document.assembly, resolved, allowMissingObjects)) {
            waitForReference(key, document.ts, document.assembly, resolved);
            return;
        }
        stopWaitingForReference(key);
        Map<String, ChainPosition> unsent = document.assembly.lowestUnsentByChain();
        if (mayGoOutNow(key, unsent)) {
            var output = recordOutput(document.assembly, emission);
            if (output == null) SettledPositions.fold(settledAhead, emission.positions());
            else writes.emit(document, output);
            rememberOutputReferences(document.assembly, resolved);
            documentSent(key, document.assembly);
        } else {
            windows.get(key).holds(document.ts, unsent);
        }
    }

    boolean waitsForOutputReferences(RootAssembly assembly,
            Map<String, Map<Object, Map<String, Object>>> resolved, boolean allowMissingObjects) {
        return hasReferenceSlots && assembly.waitsForARowItPointsAt(slots, resolved,
                allowMissingObjects, snapshotBranches.isEmpty() ? completedObjectLookups : Set.of());
    }

    void rememberOutputReferences(RootAssembly assembly, Map<String, Map<Object, Map<String, Object>>> resolved) {
        // An empty slot list still establishes the same durable empty set of missing objects.
        assembly.rememberMissingObjects(hasReferenceSlots ? slots : List.of(), resolved);
    }

    static Envelope outputDocument(long ts, String stream, RootAssembly state,
            List<EmbedSlot> slots, Map<String, Object> rendered) {
        return new Envelope(Op.INSERT, ts, stream, null, rendered, null,
                state.committable(), state.embedsNotRendered(slots, rendered));
    }

    private long stateBytes(Touched document) {
        if (store instanceof MapNestStore<?> map && map.batchesRoots()) {
            if (document.encoded == null) document.encoded = NestStateEncoding.encode(document.assembly);
            return document.encoded.length;
        }
        return StateWaveSize.of(document.assembly);
    }

    private void saveRoot(Object key, Touched document) {
        if (document.encoded == null) {
            store.save(key, document.assembly, document.heldNothing);
        } else {
            store.saveAllEncoded(Map.of(key, document.assembly), document.heldNothing ? Set.of(key) : Set.of(),
                    Map.of(key, document.encoded));
        }
    }

    private String deleteNamespace;
    private io.tapstate.spi.store.KeyedStateStore deleteReceipts;

    AssemblerProcessor withRootDeleteReceipts(String namespace, io.tapstate.spi.store.KeyedStateStore receipts) {
        deleteNamespace = namespace;
        deleteReceipts = receipts;
        return this;
    }

    private void emitRootDelete(Object key, Touched document, Envelope output) {
        if (deleteNamespace == null || initialOutputs == null || document.rootDeparture) {
            outgoing.add(document.replayDelete && vertex.partitionKey().stream().allMatch(output.before()::containsKey)
                    ? replayDeletion(key, document, output.before(), output.positions()) : output);
        } else {
            var owner = keyRow(key);
            var fields = outputStages.isEmpty() && owner.entrySet().stream().allMatch(field -> Objects.equals(field.getValue(),
                    io.tapstate.core.event.ConvertedValue.unwrap(output.before().get(field.getKey()))))
                    ? List.copyOf(owner.keySet()) : List.<String>of();
            outgoing.add(new io.tapstate.runtime.engine.NestDeleteWrite(
                    output, deleteNamespace, NestStateKeys.nameOf(key), document.replayDelete, fields));
        }
    }

    private void retireRootDeleteReceipts(Object key, RootAssembly assembly) {
        if (deleteReceipts == null || assembly.rootDeletion() == null) return;
        for (var target : assembly.rootDeletion().previous().outputs().keySet()) {
            deleteReceipts.delete(deleteNamespace, io.tapstate.core.common.NestDeleteReceiptKey.of(
                    NestStateKeys.nameOf(key), target.node()));
        }
    }

    private TapstateException unprovenRootDelete() {
        return new TapstateException(NestError.ROOT_DELETE_UNPROVEN, Map.of("node", vertex.name()), null);
    }

    private boolean belowReplayFloor(Map<String, ChainPosition> positions) {
        return !positions.isEmpty() && positions.entrySet().stream().allMatch(entry ->
                floor.of(entry.getKey()).filter(next -> entry.getValue().order().compareTo(next) < 0).isPresent());
    }

    private void settleDeleted(Object key, Touched document) {
        if (!document.rootDeleted) return;
        var retained = document.assembly.rootDeletion();
        var covered = document.replayDelete ? retained.coverage() : document.assembly.coveredByADeletion();
        var deletion = Envelope.delete(document.ts, outputStream, keyRow(key), null).withPositions(covered);
        var previous = document.assembly.outputHistory();
        var output = document.replayDelete ? retained.previous().emit(vertex, deletion, null).row()
                : recordOutput(document.assembly, deletion);
        if (initialOutputs != null && !document.rootDeparture && !document.replayDelete) {
            document.assembly.retainRootDeletion(previous, document.deleteInput, covered, new ArrayList<>((List<?>) key));
        }
        if (document.rootDeparture) {
            var other = new LinkedHashMap<>(covered);
            document.deleteInput.forEach(other::remove);
            if (output != null) output = output.withPositions(other);
            else SettledPositions.fold(settledAhead, other);
        }
        if (output != null) emitRootDelete(key, document, output);
        else if (!document.rootDeparture) SettledPositions.fold(settledAhead, covered);
        document.assembly.deletionSent();
        deleted.put(key, covered);
        // A removed root has no window left to hold a later arrival back.
        windows.remove(key);
        stopWaitingForReference(key);
    }

    private Envelope replayDeletion(Object key, Touched document, Map<String, Object> before,
            Map<String, ChainPosition> covered) {
        if (!outputStages.isEmpty() || vertex.partitionKey().stream().anyMatch(field -> before.get(field) == null)
                || !key.equals(NestKeys.valuesOf(before, vertex.partitionKey()))
                || initialOutputs.outputs().keySet().stream().anyMatch(target ->
                        target.key().stream().anyMatch(field -> before.get(field) == null))) {
            throw RootMoveAcks.unconfirmed(vertex);
        }
        return Envelope.delete(document.ts, outputStream, before, null).withPositions(covered)
                .withDeleteOwnerFields(vertex.partitionKey());
    }

    private void weighStoredRoot(Object key, Touched document) {
        refuseToLetOneDocumentGrowPastItsWidth(key, document.assembly);
        long pending = document.assembly.pending();
        // Report the violating reading before refusing it, as on the individual write path.
        store.holding(pending);
        NestLimits.refuse(vertex, key, pending, pendingLimit);
        if (refuseToKeepMoreDeletionsThanAllowed(key, document.assembly) > 0
                || hasSweepableLeafDepartures(document.assembly)) keeping.add(key);
        else keeping.remove(key);
    }

    private void drainSnapshotWrites() {
        while (!pendingSnapshots.isEmpty()) {
            try {
                var batch = pendingSnapshots.removeFirst();
                batch.saved().join();
                batch.publish().run();
            } catch (java.util.concurrent.CompletionException failed) {
                if (failed.getCause() instanceof RuntimeException cause) throw cause;
                if (failed.getCause() instanceof Error cause) throw cause;
                throw failed;
            }
        }
    }

    private void refuseTooManyLeafDepartures(Object key, RootAssembly assembly, Map<Object, Touched> touched) {
        if (assembly.leafDepartureCount() <= LEAF_DEPARTURE_LIMIT) return;
        if (!receivesRootHandovers) {
            Map<String, Optional<SourceOrder>> sampled = new LinkedHashMap<>();
            assembly.forgetLeafDeparturesBelow(leafDepartureFloor(chain -> sampled.computeIfAbsent(chain, floor::of)));
        }
        if (assembly.leafDepartureCount() > LEAF_DEPARTURE_LIMIT) {
            // The drain still settles its other roots on failure. Leave this root at its durable version.
            touched.remove(key);
            throw new TapstateException(NestError.LEAF_DEPARTURE_LIMIT_EXCEEDED,
                    Map.of("namespace", vertex.mapName(), "key", String.valueOf(key),
                            "departures", assembly.leafDepartureCount(), "limit", LEAF_DEPARTURE_LIMIT), null);
        }
    }

    /** Bounded replacement writes for independent roots ready to be saved together. */
    private final class RootWrites {
        private final NestBinding.SnapshotWrites replicaReceipts;
        private static final int KEYS = NestSnapshotBatch.MAX_ROOTS;
        private static final long BYTES = 8L * 1024 * 1024;
        private final Map<Object, Touched> pending = new LinkedHashMap<>();
        private final boolean referenceOnly = referenceOnlyRootShape();
        private final boolean ownedSnapshot;
        private final boolean expiredOwnedWindow;
        private final List<Envelope> stagedOutputs;
        private final long byteLimit;
        private long pendingBytes;

        RootWrites(NestBinding.SnapshotWrites receipts) {
            this(true, false, null, receipts);
        }
        RootWrites(boolean ownedSnapshot) { this(ownedSnapshot, false); }
        RootWrites(boolean ownedSnapshot, boolean expiringWindows) {
            this(ownedSnapshot, expiringWindows, null);
        }
        RootWrites(boolean ownedSnapshot, boolean expiringWindows, List<Envelope> stagedOutputs) {
            this(ownedSnapshot, expiringWindows, stagedOutputs, null);
        }
        RootWrites(boolean ownedSnapshot, boolean expiringWindows, List<Envelope> stagedOutputs,
                NestBinding.SnapshotWrites receipts) {
            this.replicaReceipts = receipts;
            this.ownedSnapshot = ownedSnapshot;
            this.stagedOutputs = stagedOutputs;
            this.expiredOwnedWindow = expiringWindows && rootBatch != null && !referenceOnly;
            this.byteLimit = expiredOwnedWindow || stagedOutputs != null || receipts != null
                    ? RootStateBatch.MAX_BYTES : BYTES;
        }

        void weigh(Touched document, Envelope emission) {
            if (expiredOwnedWindow) {
                document.emissionBytes = stateBytes(document) + 1024L;
            } else if (referenceOnly || ownedSnapshot) {
                document.emissionBytes = Math.max(document.assembly.rootPayloadBytes(),
                        Math.max(document.inputBytes, PayloadBytes.of(emission)));
            }
        }

        void emit(Touched document, Envelope emission) {
            if (replicaReceipts != null) document.snapshotOutput = emission;
            else if (stagedOutputs == null) outgoing.add(emission);
            else stagedOutputs.add(emission);
        }

        boolean canGroup(Object key, Touched document) {
            if (replicaReceipts != null) {
                // A filtered or waiting root has only state to save. Mixed coverage also needs
                // state first because it cannot receive a full-load target acknowledgement.
                var output = document.snapshotOutput;
                if (output == null || !replicaReceipts.covers(output)) return false;
                if (document.emissionBytes < 0 || document.rootDeleted || document.handover != null) {
                    throw RootMoveAcks.unconfirmed(vertex);
                }
                document.emissionBytes = Math.max(document.emissionBytes, stateBytes(document));
                return true;
            }
            if (expiredOwnedWindow) return document.emissionBytes >= 0 && document.emissionBytes <= byteLimit;
            if (stagedOutputs != null && isOwedAHandOver(key)) return false;
            // A deep snapshot can save a child waiting for its parent without publishing a root.
            if (stagedOutputs != null) document.emissionBytes = Math.max(0, document.emissionBytes);
            if ((ownedSnapshot || initialOutputs != null) && document.emissionBytes >= 0) {
                document.emissionBytes = Math.max(document.emissionBytes, stateBytes(document));
            }
            return (referenceOnly || ownedSnapshot) && !document.rootDeleted
                    && document.emissionBytes >= 0 && document.emissionBytes <= byteLimit
                    && (stagedOutputs == null ? document.assembly.pending() == 0 : document.assembly.pending() <= pendingLimit)
                    && document.assembly.tombstones() == 0
                    && document.assembly.elements() <= elementLimit;
        }

        void add(Object key, Touched document) {
            if (!pending.isEmpty() && (pending.size() == KEYS || document.emissionBytes > byteLimit - pendingBytes)) flush();
            pending.put(key, document);
            pendingBytes += document.emissionBytes;
        }

        void flush() {
            if (pending.isEmpty()) return;
            if (replicaReceipts != null) {
                var documents = pending.values().stream().map(document -> document.snapshotOutput).toList();
                var states = new LinkedHashMap<Object, RootAssembly>();
                var encoded = new LinkedHashMap<Object, byte[]>();
                var first = new LinkedHashSet<Object>();
                pending.forEach((key, document) -> {
                    weighStoredRoot(key, document);
                    states.put(key, document.assembly);
                    if (document.heldNothing) first.add(key);
                    if (document.encoded != null) encoded.put(key, document.encoded);
                });
                if (pendingSnapshots.size() >= 2) drainSnapshotWrites();
                var confirmed = replicaReceipts.protect(documents);
                Runnable persist;
                Runnable publish;
                if (store instanceof MapNestStore<RootAssembly> map && map.batchesRoots()) {
                    persist = () -> map.persistSnapshot(states, encoded);
                    publish = () -> map.publishSnapshot(states);
                } else {
                    persist = () -> store.saveAllEncoded(states, first, encoded);
                    publish = () -> {};
                }
                var saved = java.util.concurrent.CompletableFuture.runAsync(() -> {
                    persist.run();
                    confirmed.run();
                }, task -> Thread.ofVirtual().name("nest-snapshot-state").start(task));
                pendingSnapshots.addLast(new PendingSnapshot(Set.copyOf(states.keySet()), saved, publish));
                outgoing.addAll(documents);
                pending.clear();
                pendingBytes = 0;
                return;
            }
            if (pending.size() == 1) {
                var only = pending.entrySet().iterator().next();
                saveRoot(only.getKey(), only.getValue());
            } else {
                Map<Object, RootAssembly> states = new LinkedHashMap<>();
                Set<Object> firstFilings = new LinkedHashSet<>();
                Map<Object, byte[]> encoded = new LinkedHashMap<>();
                pending.forEach((key, document) -> {
                    states.put(key, document.assembly);
                    if (document.heldNothing) firstFilings.add(key);
                    if (document.encoded != null) encoded.put(key, document.encoded);
                });
                // Outputs remain queued until the whole acknowledged replacement wave succeeds.
                store.saveAllEncoded(states, firstFilings, encoded);
            }
            // Expired windows only settle delivery metadata on already checked root states.
            if (!expiredOwnedWindow) pending.forEach(AssemblerProcessor.this::weighStoredRoot);
            pending.clear();
            pendingBytes = 0;
        }
    }

    /**
     * Whether this document is still waiting for rows that belong in it, in which case it is not shown at
     * all until they arrive.
     *
     * <p>A key gaining a tree routinely has its root row in hand before anything has been parked for it, and
     * rendered then, what goes downstream is a document with its whole tree missing. The version after it is
     * correct, so nothing stays wrong; what is wrong is that anything reading in between sees a document the
     * source never had, and a sink that fans out has already passed it on. Held back, a reader sees the state
     * before the move for a moment longer and then the whole thing.
     *
     * <p>Deliberately not the window mechanism beside it. A window ends on a clock and would send the half
     * built document when it ran out, which is the one outcome this exists to prevent; what ends this is the
     * rows arriving, or the wait being given up on where they never do.
     *
     * <p>Asked by walking what is owed rather than by keeping a second index of it: the map is bounded by the
     * moves actually in flight, and a mirror of it is one more thing that can disagree with the truth.
     */
    private boolean isOwedAHandOver(Object key) {
        if (owed.isEmpty()) {
            return false;
        }
        for (Owed awaited : owed.values()) {
            if (awaited.key().equals(key)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a document that has just changed may go out now, opening or re-opening its window if it may.
     *
     * <p>Leading edge: a document nobody has been writing to goes out on the spot and opens the window
     * behind it, so a root changing less often than the window pays nothing for it at all. Trailing edge
     * would delay every change by the window to merge the ones that mostly are not there.
     */
    private boolean mayGoOutNow(Object key, Map<String, ChainPosition> unsent) {
        if (sending.windowMillis() <= 0) {
            return true;
        }
        long now = clock.millis();
        Window window = windows.get(key);
        if (window == null) {
            windows.put(key, new Window(now));
            return true;
        }
        if (now - window.openedAt < sending.windowMillis() && !theBoundIsAlreadyPast(unsent)) {
            return false;
        }
        window.reopen(now);
        return true;
    }

    /**
     * Whether this level has already let the frontier past something this version is carrying. Folding is a
     * delay, and a delay is free only while the frontier is still behind what is being delayed.
     *
     * <p>A change waiting for an ancestor is deliberately not counted among what this level holds the
     * frontier below - it is in this level's state, it comes back out when its ancestor arrives, and
     * counting it would pin a source on a foreign key pointing at a row that never comes. So the bound on
     * its chain goes on climbing past it. When the ancestor does arrive, the change joins its document, and
     * a document that has changed and not gone out <em>is</em> counted: the same change crosses into the
     * held set underneath a bound already published past it. Folded from there, no restart replays it - the
     * source resumes above it - and no later version sends it either, because none is due for that root. It
     * goes out now instead, which is the only moment left at which anything can.
     */
    private boolean theBoundIsAlreadyPast(Map<String, ChainPosition> unsent) {
        if (bounds == null) {
            return false;
        }
        for (Map.Entry<String, ChainPosition> held : unsent.entrySet()) {
            if (bounds.hasPassed(held.getKey(), held.getValue().order())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Sends every document whose window has run out with something folded into it, and ends the windows
     * that ran out with nothing. Without this a folded change waits for the next change to that same root,
     * which for the root that just went quiet is never: the sink keeps the version before it, the job stays
     * RUNNING, and nothing counts an error.
     *
     * <p>Reading the state back is the cost of not keeping it here, and it is bounded by what it is for:
     * once per window per document that actually changed, never per idle turn. A window that ran out with
     * nothing folded into it is dropped without reading anything.
     */
    private boolean sendWhatWindowsHaveRunOutOn() {
        return sendFolded(true);
    }

    /**
     * Sends what every window is still holding, run out or not. Nothing else will run: the inputs are
     * done, so no drain and no idle turn is coming, and a version folded into a window that never ends is
     * one this level took in and nobody will ever see. A finite run - a backfill, a test, a pipeline
     * stopped on purpose - would otherwise end with its last version of every recently changed document
     * missing, and the sink holding the version before it with nothing reported.
     */
    @Override
    public boolean complete() {
        if (prepared != null && !flushPrepared()) return false;
        drainSnapshotWrites();
        if (!flush()) {
            return false;
        }
        if (!settledMissingReferencesOnComplete && !flushingCompletedReferenceBatch) {
            if (referencesToSettleOnComplete == null) {
                referencesToSettleOnComplete = List.copyOf(waiting).iterator();
            }
            Map<Object, Touched> touched = new LinkedHashMap<>();
            int examined = 0;
            while (referencesToSettleOnComplete.hasNext() && examined < DrainFolding.MAX_KEYS_HELD) {
                Object key = referencesToSettleOnComplete.next();
                examined++;
                RootAssembly assembly = store.load(key);
                if (assembly == null) {
                    stopWaitingForReference(key);
                    continue;
                }
                Touched document = new Touched(assembly, false);
                document.ts = waitingTimestamps.getOrDefault(key, 0L);
                touched.put(key, document);
            }
            // All inputs ended normally. An object with no row is absent from its document; the
            // bounded preview also settles the other shapes against its deliberately finite sample.
            settle(touched, settleMissingReferencesOnComplete, true);
            settledMissingReferencesOnComplete = !referencesToSettleOnComplete.hasNext();
            if (settledMissingReferencesOnComplete) {
                referencesToSettleOnComplete = null;
            }
            flushingCompletedReferenceBatch = true;
        }
        if (!flush() || !sendFolded(false, true)) {
            return false;
        }
        flushingCompletedReferenceBatch = false;
        // Flush each bounded batch before taking in another. The last send can clear a window's hold
        // without going through sendFolded, so release its bound here too, retrying a refused offer.
        return settledMissingReferencesOnComplete && (bounds == null || bounds.release(this::offerBound));
    }

    private void waitForReference(Object key, long ts, RootAssembly assembly,
            Map<String, Map<Object, Map<String, Object>>> resolved) {
        waiting.add(key);
        waitingTimestamps.put(key, ts);
        Set<String> incomplete = new LinkedHashSet<>(lookupSnapshots.keySet());
        incomplete.removeAll(completedObjectLookups);
        if (!snapshotBranches.isEmpty()
                || !incomplete.isEmpty() && assembly.waitsForObjectSnapshot(slots, resolved, incomplete)) {
            waitingPositions.put(key, assembly.lowestUnsentByChain());
        } else {
            releaseReferenceHold(key);
        }
    }

    private void stopWaitingForReference(Object key) {
        waiting.remove(key);
        waitingTimestamps.remove(key);
        releaseReferenceHold(key);
    }

    private void releaseReferenceHold(Object key) {
        if (waitingPositions.remove(key) != null && bounds != null) boundReleasePending = true;
    }

    private boolean sendFolded(boolean onlyWhatHasRunOut) {
        return sendFolded(onlyWhatHasRunOut, false);
    }

    private boolean sendFolded(boolean onlyWhatHasRunOut, boolean allowMissingObjects) {
        if (windows.isEmpty()) return flush();
        long now = clock.millis();
        boolean letGo = false;
        RootWrites writes = new RootWrites(false, onlyWhatHasRunOut);
        Iterator<Map.Entry<Object, Window>> open = windows.entrySet().iterator();
        boolean measured = false;
        long started = 0;
        long priorOutputStages = outputStageNanos;
        boolean succeeded = false;
        try {
            while (open.hasNext()) {
                Map.Entry<Object, Window> entry = open.next();
                Window window = entry.getValue();
                if (!onlyWhatHasRunOut || now - window.openedAt >= sending.windowMillis()) {
                    if (window.unsent == null) {
                        open.remove();
                    } else if (!isOwedAHandOver(entry.getKey()) && !waiting.contains(entry.getKey())) {
                        // Neither an owed subtree nor a known missing reference is released on a clock.
                        // Skipping known waits before reading also prevents repeated cold misses on idle turns.
                        if (!measured && observation.get() != null) {
                            started = System.nanoTime();
                            measured = true;
                        }
                        letGo = sendWindow(entry, open, now, allowMissingObjects, writes) || letGo;
                    }
                }
            }
            writes.flush();
            succeeded = true;
        } finally {
            if (measured) recordAssembly(started, priorOutputStages, succeeded);
        }
        if (!flush()) return false;
        // A bound follows the actual output; queued documents must never be overtaken.
        return !letGo || bounds == null || bounds.release(this::offerBound);
    }

    private boolean sendWindow(Map.Entry<Object, Window> entry, Iterator<Map.Entry<Object, Window>> open,
            long now, boolean allowMissingObjects, RootWrites writes) {
        Window window = entry.getValue();
        RootAssembly assembly = store.load(entry.getKey());
        Map<String, Map<Object, Map<String, Object>>> references = assembly == null
                ? Map.of()
                : referencesFor(assembly);
        Optional<Map<String, Object>> rendered = assembly == null
                ? Optional.empty()
                : assembly.render(slots, references, String.valueOf(entry.getKey()), store::folded);
        if (assembly != null && assembly.awaitingRootChange()) {
            waitingPositions.put(entry.getKey(), assembly.lowestUnsentByChain());
            assembly.compact(relations);
        }
        if (rendered.isEmpty()) {
            open.remove();
            return false;
        }
        // The same as the hold above, and for the same reason: a window running out is a clock, and a
        // clock is exactly what must not release a document that is still missing a row it names.
        if (!(allowMissingObjects && settleMissingReferencesOnComplete)
                && waitsForOutputReferences(assembly, references, allowMissingObjects)) {
            // Recorded as well as skipped, so the next turn takes the cheap exit above rather than
            // reading the same absence again. A restart arrives here with nothing recorded, which is
            // what this covers: the drain that first saw the wait may be on the other side of it.
            waitForReference(entry.getKey(), window.ts, assembly, references);
            return false;
        }
        stopWaitingForReference(entry.getKey());
        Envelope emission = outputDocument(window.ts, outputStream, assembly, slots, rendered.get());
        var output = recordOutput(assembly, emission);
        if (output == null) SettledPositions.fold(settledAhead, emission.positions());
        else outgoing.add(output);
        rememberOutputReferences(assembly, references);
        documentSent(entry.getKey(), assembly);
        Touched document = new Touched(assembly, false);
        compactChildren(document);
        writes.weigh(document, emission);
        if (writes.canGroup(entry.getKey(), document)) {
            writes.add(entry.getKey(), document);
        } else {
            writes.flush();
            saveRoot(entry.getKey(), document);
        }
        window.reopen(now);
        return true;
    }

    /**
     * Queues on, for each chain, a position that needs no further document here, once this level holds
     * nothing lower on that chain.
     *
     * <p><b>Held rather than passed straight on, and the hold is the whole of what makes it safe.</b> What
     * it says is true where it was said: those rows are durable and no further record about them is needed.
     * What it cannot see is a document sitting here in its window holding a <em>lower</em> position on the same
     * chain - a document that is not durable anywhere, because a word about a row it points at changes
     * nothing in the state, only what has to be drawn again. Let past that document, this would have a sink
     * ack above a change that is then neither delivered nor replayable: the document stays at its previous
     * version for ever, the job running and every count healthy.
     *
     * <p>So the condition is the one the bound already uses, asked of the same reading: whatever a window
     * or an uncollected hand-over keeps this level's promise below, keeps this below it too. Queued after
     * the documents whose windows just ran out, for the same reason a bound is - one sent ahead of what is
     * queued behind it would say those documents had gone.
     */
    private boolean passOnWhatOwesNothing() {
        if (settledAhead.isEmpty()) {
            return true;
        }
        Map<String, ChainPosition> free = new LinkedHashMap<>();
        settledAhead.entrySet().removeIf(entry -> {
            SourceOrder unsent = lowestUnsentOn(entry.getKey());
            if (unsent != null && unsent.compareTo(entry.getValue().order()) <= 0) {
                return false;
            }
            free.put(entry.getKey(), entry.getValue());
            return true;
        });
        if (free.isEmpty()) {
            return true;
        }
        outgoing.add(new SettledPositions(free));
        // Flushed here rather than left to whatever runs next: every caller has already flushed by the
        // time this is reached, so a word only queued would wait for the next turn that happens to flush
        // - and on the stream this is for, that turn is one no further row is coming to cause.
        return flush();
    }

    /**
     * The lowest position on {@code chain} that a window is holding back, or null when none is. This is the
     * whole of what this level keeps the frontier below: everything else it holds is written through with
     * the state and comes back out on its own.
     */
    private SourceOrder lowestUnsentOn(String chain) {
        SourceOrder lowest = null;
        for (Map<String, ChainPosition> positions : waitingPositions.values()) {
            ChainPosition held = positions.get(chain);
            if (held != null && (lowest == null || held.order().compareTo(lowest) < 0)) {
                lowest = held.order();
            }
        }
        for (Window window : windows.values()) {
            if (window.unsent == null) {
                continue;
            }
            ChainPosition held = window.unsent.get(chain);
            if (held != null && (lowest == null || held.order().compareTo(lowest) < 0)) {
                lowest = held.order();
            }
        }
        for (Held outstanding : handedOver.values()) {
            ChainPosition held = outstanding.since().get(chain);
            if (held != null && (lowest == null || held.order().compareTo(lowest) < 0)) {
                lowest = held.order();
            }
        }
        // The half that arrives first holds nothing durable, which is exactly why it has to hold the
        // frontier: what it knows - that this key is owed a document - is in memory alone, and a restart
        // above the change that made it owed leaves nobody to ask again.
        for (Owed outstanding : owed.values()) {
            ChainPosition held = outstanding.since().get(chain);
            if (held != null && (lowest == null || held.order().compareTo(lowest) < 0)) {
                lowest = held.order();
            }
        }
        return lowest;
    }

    /** Documents already warned about, bounded so a nest of many wide documents cannot grow it without end. */
    private final Set<Object> warnedWide = new HashSet<>();
    private static final int WARNED_WIDE_LIMIT = 1_000;
    private transient com.hazelcast.logging.ILogger logger;
    private final long rollupBoundary;

    /**
     * Says once per document, while the pipeline runs, that a document whose tree carries rollup fields has
     * grown past the width rollups keep up with. The estimate given when the pipeline was applied is an
     * average and cannot see a skewed document; this sees each one as it is. The count is the document's
     * elements across its levels, which bounds the widest of them.
     */
    private void warnOfARollupDocumentPastItsWidth(Object key, long elements) {
        if (elements <= rollupBoundary || logger == null || warnedWide.size() >= WARNED_WIDE_LIMIT
                || !warnedWide.add(key)) {
            return;
        }
        logger.warning(io.tapstate.core.common.NestSizingErrorDefinitions.ROLLUP_LEVEL_WIDE.code() + ": document " + keyRow(key) + " holds " + elements
                + " elements and carries rollup fields, past the " + rollupBoundary + " elements of its width a"
                + " rollup keeps up with; every change rewrites the document and refolds the whole level");
    }

    /** The smallest element boundary among the tree's rollup fields; no boundary where it carries none. */
    private static long rollupBoundaryOf(List<EmbedSlot> slots) {
        long smallest = Long.MAX_VALUE;
        for (EmbedSlot slot : slots) {
            for (var spec : slot.rollups()) {
                smallest = Math.min(smallest, spec.elementBoundary());
            }
            smallest = Math.min(smallest, rollupBoundaryOf(slot.children()));
        }
        return smallest;
    }

    /**
     * Stops the job once one document has absorbed more elements than it is allowed to. Checked per
     * document rather than across the nest: how wide one has grown says nothing about the others, and a
     * limit spent by whichever document happened to be assembled first would fail the rest for its width.
     *
     * <p>This bounds memory where a count of entries cannot. A document is rendered whole, so however much
     * it holds is what has to be there at once, and no eviction reaches inside one.
     */
    private void refuseToLetOneDocumentGrowPastItsWidth(Object key, RootAssembly assembly) {
        long elements = assembly.elements();
        warnOfARollupDocumentPastItsWidth(key, elements);
        if (elements > elementLimit) {
            throw new TapstateException(NestError.ROOT_FANOUT_LIMIT_EXCEEDED,
                    Map.of("rootKey", String.valueOf(keyRow(key)), "elements", elements,
                            "limit", elementLimit), null);
        }
    }

    /**
     * Stops the job once one document keeps more records of deleted elements than it is allowed to, and
     * answers with how many it is left keeping.
     *
     * <p><b>What may be dropped is dropped before the count is weighed</b>, which is what makes this limit
     * mean something an operator can act on. The sweep that drops them runs when nothing is arriving, so a
     * vertex that never goes idle would otherwise fail for being busy — and a limit that fires on load says
     * nothing about the frontier, which is the one thing reaching it is supposed to report.
     *
     * <p>That crossing to the durable plane is paid only by a document already at its limit, never by every
     * document on every drain: below the limit this reads a count and returns.
     */
    private long refuseToKeepMoreDeletionsThanAllowed(Object key, RootAssembly assembly) {
        long kept = assembly.tombstones();
        if (kept <= tombstoneLimit) {
            return kept;
        }
        if (assembly.forgetDeletionsBelow(floor) > 0) {
            store.save(key, assembly);
            kept = assembly.tombstones();
        }
        if (kept > tombstoneLimit) {
            throw new TapstateException(NestError.TOMBSTONE_LIMIT_EXCEEDED,
                    Map.of("namespace", vertex.mapName(), "key", String.valueOf(key),
                            "tombstones", kept, "limit", tombstoneLimit), null);
        }
        return kept;
    }

    /** The key of a document that is gone, as the row a sink needs to find and remove it. */
    private Map<String, Object> keyRow(Object key) {
        List<?> values = (List<?>) key;
        Map<String, Object> row = new LinkedHashMap<>();
        List<String> fields = vertex.partitionKey();
        for (int i = 0; i < fields.size(); i++) {
            row.put(fields.get(i), values.get(i));
        }
        return row;
    }

    /** A replay behind a replacement root has no subtree to move and no target row to emit. */
    private Touched movedRoot(Object key, Envelope event, SourceOrder order, Map<Object, Touched> touched) {
        boolean alreadyTouched = touched.containsKey(key);
        Touched document = touched(key, touched);
        if (!document.assembly.rootHasPassed(order)) return document;
        if (!alreadyTouched) touched.remove(key);
        SettledPositions.fold(settledAhead, event.positions());
        return null;
    }

    private Touched touched(Object key, Map<Object, Touched> touched) {
        ReferenceState known = recentReferenceStates.remove(key);
        return touched.computeIfAbsent(key, k -> {
            RootAssembly held = prefetchedRoots.containsKey(k) ? prefetchedRoots.remove(k)
                    : known == ReferenceState.ABSENT ? null : store.load(k);
            // Whether anything was there is carried to the write at the end of the drain rather than worked
            // out again there. Only the read can answer it - a write that asked would be the very fetch the
            // answer exists to save - and by then the state to be written is there either way, so the two
            // cases are the same object and tell nothing apart.
            return held == null ? new Touched(newAssembly(), true) : new Touched(held, false);
        });
    }

    private void documentSent(Object key, RootAssembly assembly) {
        assembly.documentSent();
        if (assembly.mayNeedReferenceUpdate()) {
            recentReferenceStates.remove(key);
        } else {
            rememberReferenceState(key, ReferenceState.COMPLETE);
        }
    }

    private void rememberReferenceState(Object key, ReferenceState state) {
        recentReferenceStates.put(key, state);
        if (recentReferenceStates.size() > MAX_RECENT_REFERENCE_STATES) {
            recentReferenceStates.remove(recentReferenceStates.keySet().iterator().next());
        }
    }

    private enum ReferenceState {
        ABSENT, COMPLETE
    }

    private boolean flushReady() {
        if (rootBatch != null && rootBatch.pending() && !rootBatch.due()) return true;
        return flush();
    }

    private boolean flush() {
        if (rootBatch != null) rootBatch.flush();
        long rendered = 0;
        while (!outgoing.isEmpty()) {
            Object next = outgoing.peek();
            boolean accepted = tryEmit(next);
            if (observation.get() != null && next instanceof Envelope row) observation.get().offered(row, accepted);
            if (!accepted) break;
            if (vertex.pathId().isEmpty() && next instanceof Envelope document && document.op() == io.tapstate.core.event.Op.INSERT) {
                rendered++;
            }
            outgoing.poll();
        }
        if (rendered > 0) store.rendered(rendered);
        if (!outgoing.isEmpty()) return false;
        // A reference wake or an expired handover can clear the last hold without another watermark.
        // Retry a refused bound only after all preceding documents have left.
        if (boundReleasePending) {
            if (!bounds.release(this::offerBound)) return false;
            boundReleasePending = false;
        }
        return true;
    }

    /** One document being worked on during a drain, before it is stored and emitted. */
    private static final class Touched {

        private final RootAssembly assembly;

        /**
         * That the read starting this document found nothing under its key. It says which write this
         * document is stored by at the end of the drain, and nothing else: both writes store the same
         * thing, so being wrong here costs a copy or a trip rather than a value.
         */
        private final boolean heldNothing;

        private boolean rootDeleted;
        private Envelope snapshotOutput;
        private boolean rootDeparture;
        private boolean replayDelete;
        private Map<String, ChainPosition> deleteInput = Map.of();
        private RootMoveAcks.Ticket moveTicket;
        private RootMoveAcks.Ticket handover;
        private boolean leaving;
        private byte[] encoded;
        private long emissionBytes = -1;
        private long inputBytes = -1;
        private long ts;

        private void confirmAfterSave(RootMoveAcks.Ticket ticket, boolean departure) {
            handover = ticket;
            leaving = departure;
        }

        private Touched(RootAssembly assembly, boolean heldNothing) {
            this.assembly = assembly;
            this.heldNothing = heldNothing;
        }
    }

    /** The window open over one document: when it opened, and what it is holding back if anything. */
    private static final class Window {

        private long openedAt;

        /**
         * The lowest position per chain of what a send folded into this window is keeping from the
         * frontier, or null when nothing has been folded in. Null rather than an empty map: an empty map
         * would read as "holding nothing on any chain", which is true of both, and the two are told apart
         * everywhere else by which one ends the window.
         */
        private Map<String, ChainPosition> unsent;

        /** The event time of the last change folded in, which is what the document goes out carrying. */
        private long ts;

        private Window(long openedAt) {
            this.openedAt = openedAt;
        }

        private void holds(long ts, Map<String, ChainPosition> lowestUnsent) {
            this.ts = ts;
            this.unsent = lowestUnsent;
        }

        private void reopen(long now) {
            this.openedAt = now;
            this.unsent = null;
        }
    }
}
