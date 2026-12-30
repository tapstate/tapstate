package io.tapstate.runtime.engine.nest;

import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.Inbox;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.Watermark;
import com.hazelcast.jet.datamodel.Tuple2;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.PayloadBytes;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.lifecycle.Stage;
import io.tapstate.core.lifecycle.Staged;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.LevelBounds;
import io.tapstate.runtime.engine.ReplayFloor;
import io.tapstate.runtime.engine.ReplayFloorFactory;
import io.tapstate.runtime.engine.SettledPositions;
import io.tapstate.runtime.engine.StageTimer;
import io.tapstate.spi.store.IoError;
import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Serializes registration with withdrawal. Only original input promises close a gap in a chain. */
final class NestMembershipProcessor extends AbstractProcessor implements Staged {
    private record Input(String alias, Envelope event) {}
    private final Map<Integer, String> aliases;
    private final NestTopology topology;
    private final NestSettings settings;
    private final NestBinding.NestStores stores;
    private final LevelBounds inputs;
    private final LevelBounds outputs;
    private final Map<String, TreeMap<SourceOrder, ArrayDeque<Input>>> queued = new LinkedHashMap<>();
    private final Map<Byte, Watermark> deferred = new LinkedHashMap<>();
    private long pending;
    private long bytes;
    private Envelope active;
    private Iterator<NestMembership.Update> cursor;
    private Object offering;
    private NestMembership membership;
    private NestDeleteReplay deletions;
    private final Map<Integer, List<String>> sourceChains;
    private ReplayFloorFactory replayFloor = ReplayFloorFactory.NONE;
    private ReplayFloor floor = ReplayFloor.NONE;
    private NestClock clock = NestClock.SYSTEM;
    private long nextSweep;

    NestMembershipProcessor withDeleteRecovery(ReplayFloorFactory factory, NestClock time) {
        replayFloor = factory;
        clock = time;
        return this;
    }

    private NestBinding.ReplicaSnapshotRows discovery;
    private NestBinding.ReplicaLookups replicas = NestBinding.ReplicaLookups.NONE;

    NestMembershipProcessor withReplicas(NestBinding.ReplicaLookups replicas) {
        this.replicas = replicas;
        return this;
    }
    private NestFailureRecording failures;
    private StageTimer timer = StageTimer.none(Stage.NEST);

    NestMembershipProcessor(NestTopology topology, NestSettings settings, NestBinding.NestStores stores,
            Map<Integer, String> aliases, ChainAxes axes, Map<Integer, List<String>> chains) {
        this.topology = topology;
        this.settings = settings;
        this.stores = stores;
        this.aliases = aliases;
        sourceChains = chains == null ? Map.of() : Map.copyOf(chains);
        inputs = axes == null ? null : new LevelBounds(chains, axes, LevelBounds.HOLDS_NOTHING);
        outputs = axes == null ? null : new LevelBounds(chains, axes, this::lowestHeld);
    }

    @Override public Stage stage() { return Stage.NEST; }
    @Override public boolean isCooperative() { return false; }

    @Override protected void init(Processor.Context context) {
        var bound = stores.bind(context.hazelcastInstance(), JetNestStateGauge::new);
        var root = topology.assembler();
        var members = bound.forMembers(root);
        failures = NestFailureRecording.of(context);
        deletions = failures.recording(() -> new NestDeleteReplay(topology, members, settings, aliases, sourceChains));
        membership = new NestMembership(topology, members, bound.forLinks(root), settings, bound::forLookup)
                .withDeleteReplay(deletions);
        floor = replayFloor.resolve(context.hazelcastInstance());
        discovery = replicas.bindSnapshot(context.hazelcastInstance(), root);
        var sources = replicas.bindRows(context.hazelcastInstance(), root);
        if (!sources.isEmpty()) membership.withRelations(new NestRelations(topology, sources));
        timer = StageTimer.of(stage(), context);
    }

    private SourceOrder lowestHeld(String chain) {
        var queue = queued.get(chain);
        SourceOrder first = queue == null || queue.isEmpty() ? null : queue.firstKey();
        var held = active == null ? null : active.positions().get(chain);
        if (held == null || held.order() == null) return first;
        return first == null || held.order().compareTo(first) < 0 ? held.order() : first;
    }

    @Override public void process(int ordinal, Inbox inbox) {
        if (inbox.isEmpty()) return;
        long started = timer.begin();
        try {
            super.process(ordinal, inbox);
        } finally {
            timer.end(started);
        }
    }

    @Override protected boolean tryProcess(int ordinal, Object item) {
        return failures.recording(() -> {
            reclaim();
            if (!pump(false)) return false;
            if (item instanceof SettledPositions) offering = item;
            else {
                var event = (Envelope) item;
                var input = new Input(aliases.get(ordinal), event);
                if (inputs == null || NestKeys.orderOf(event).seq() == SourceOrder.SNAPSHOT_SEQ) start(input);
                else {
                    var root = topology.assembler();
                    NestLimits.refuse(root, root.name(), pending + 1, settings.pendingAllowedIn(root.mapName()));
                    bytes += PayloadBytes.of(event);
                    if (bytes > 32L * 1024 * 1024)
                        throw new TapstateException(IoError.DOCUMENT_TOO_LARGE, Map.of("id", root.name()), null);
                    queued.computeIfAbsent(event.src(), ignored -> new TreeMap<>())
                            .computeIfAbsent(NestKeys.orderOf(event), ignored -> new ArrayDeque<>()).add(input);
                    pending++;
                }
            }
            pump(false);
            return true;
        });
    }

    private void start(Input input) {
        active = input.event();
        if (discovery != null && !NestKeys.isDeletion(active)) {
            var stream = topology.streams().stream().filter(candidate -> candidate.alias().equals(input.alias()))
                    .findFirst().orElseThrow();
            if (membership.needsDiscovery(stream, active)) {
                for (var child : discovery.descendants(stream.pathId(), active)) {
                    var branch = discovery.branches().stream()
                            .filter(candidate -> candidate.ordinal() == child.inboundOrdinal()).findFirst().orElseThrow();
                    // Register only. Synthetic READs neither consume child log records nor publish independent roots.
                    membership.apply(branch.edge().alias(), child.row());
                }
            }
        }
        cursor = membership.apply(input.alias(), active);
        if (!cursor.hasNext()) offering = new SettledPositions(active.positions());
    }

    private void reclaim() {
        long now = clock.millis();
        if (now < nextSweep) return;
        int retired = deletions.pending() ? deletions.sweep(floor.forReleaseSweep()) : 0;
        nextSweep = retired == 0 ? now + NestDeleteReplay.SWEEP_MILLIS : now;
    }

    private boolean pump(boolean complete) {
        while (true) {
            if (offering != null) {
                if (!tryEmit(offering)) return false;
                offering = null;
            }
            if (cursor != null && cursor.hasNext()) {
                // Keep Envelope on its own wire serializer, outside the serializable membership image.
                offering = Tuple2.tuple2(active, cursor.next());
                continue;
            }
            cursor = null;
            active = null;
            Input next = next(complete);
            if (next == null) {
                for (var it = deferred.values().iterator(); it.hasNext();) {
                    if (!tryEmit(it.next())) return false;
                    it.remove();
                }
                return outputs == null || outputs.release(this::tryEmit);
            }
            start(next);
        }
    }

    private Input next(boolean complete) {
        for (var entry : queued.entrySet()) {
            var queue = entry.getValue();
            if (queue.isEmpty() || !complete && !inputs.hasPassed(entry.getKey(), queue.firstKey())) continue;
            var batch = queue.firstEntry().getValue();
            var input = batch.remove();
            if (batch.isEmpty()) queue.pollFirstEntry();
            pending--;
            bytes -= PayloadBytes.of(input.event());
            return input;
        }
        return null;
    }

    @Override public boolean tryProcessWatermark(int ordinal, Watermark mark) {
        if (inputs == null) return true;
        return failures.recording(() -> {
            inputs.observe(ordinal, mark.key(), mark.timestamp());
            outputs.advance(ordinal, mark, watermark -> {
                deferred.put(watermark.key(), watermark);
                return true;
            });
            pump(false);
            return true;
        });
    }

    @Override public boolean tryProcessWatermark(Watermark mark) {
        return inputs != null || pump(false) && super.tryProcessWatermark(mark);
    }

    @Override public boolean tryProcess() {
        return failures.recording(() -> { reclaim(); return pump(false); });
    }

    @Override public boolean complete() {
        return failures.recording(() -> { reclaim(); return pump(true); });
    }
}
