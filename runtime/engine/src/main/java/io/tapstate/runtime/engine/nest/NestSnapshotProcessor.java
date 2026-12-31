package io.tapstate.runtime.engine.nest;

import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.Inbox;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.Watermark;
import com.hazelcast.jet.datamodel.Tuple2;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.PayloadBytes;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.lifecycle.Stage;
import io.tapstate.core.lifecycle.Staged;
import io.tapstate.runtime.engine.JetLiveExecution;
import io.tapstate.runtime.engine.StageTimer;
import java.io.Serializable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;

/** One bounded wave per lane. Only the replica I/O runs away from the Jet worker. */
final class NestSnapshotProcessor extends AbstractProcessor implements Staged {
    record Tree(UUID wave, List<NestElement> elements, Map<String, Map<Object, Map<String, Object>>> references,
            Map<String, ChainPosition> rootPositions) implements Serializable {
        Tree(UUID wave, Map<String, ChainPosition> rootPositions) { this(wave, new ArrayList<>(), new LinkedHashMap<>(), rootPositions); }
    }

    record Registration(List<Object> key, Object parent, String stream, ChainPosition position,
            Map<String, Object> selection, List<List<Object>> referrers,
            Map<String, ChainPosition> rootPositions) implements Serializable {}
    record Delivery(RootMoveAcks.Ticket ticket, Registration registration) implements Serializable {}
    record Send(int ordinal, Registration registration) {}
    private record Parent(Envelope event, Tree tree, boolean snapshot) {}
    record Wave(List<Tuple2<Envelope, Tree>> roots, List<Send> registrations) {}

    private final NestTopology topology;
    private final NestBinding.ReplicaLookups replicas;
    private final long deadlineMillis;
    private final boolean groupReads;
    private final boolean singleOwner;
    private NestSnapshotBatch sending;
    private NestBinding.ReplicaSnapshotRows rows;
    private RootMoveAcks.Inbox receipts;
    private FutureTask<Wave> reading;
    private NestFailureRecording failures = NestFailureRecording.of(null);
    private Processor.Context context;
    private StageTimer timer;
    private final ArrayDeque<RootMoveAcks.Ticket> pending = new ArrayDeque<>();
    private Wave wave;
    private final ArrayDeque<Envelope> staged = new ArrayDeque<>();
    private Delivery offering;
    private int sent;
    private int released;
    private long started;

    NestSnapshotProcessor(NestTopology topology, NestBinding.ReplicaLookups replicas, long deadlineMillis,
            boolean groupReads, boolean singleOwner) {
        this.groupReads = groupReads;
        this.singleOwner = singleOwner;
        this.topology = topology;
        this.replicas = replicas;
        this.deadlineMillis = deadlineMillis;
    }

    @Override public Stage stage() { return Stage.NEST; }

    @Override public boolean isCooperative() { return true; }

    @Override protected void init(Processor.Context context) {
        failures = NestFailureRecording.of(context);
        this.context = context;
        receipts = new RootMoveAcks.Inbox(context.hazelcastInstance());
        rows = replicas.bindSnapshot(context.hazelcastInstance(), topology.assembler());
    }

    private boolean needsDiscovery(Envelope event) {
        if (event.op() == Op.READ || event.op() == Op.INSERT) return true;
        var root = topology.assembler();
        return root.inbound().getFirst().tracksKeyChanges() && RootMoveDispatcher.changesRootKey(root, event);
    }

    @Override public void process(int ordinal, Inbox inbox) {
        if (!pump()) return;
        while (!inbox.isEmpty()) {
            if (!(inbox.peek() instanceof Envelope event) || !needsDiscovery(event)) {
                if (!tryEmit(0, inbox.peek())) return;
                inbox.remove();
                continue;
            }
            var batch = new ArrayList<Envelope>();
            var keys = new HashSet<List<Object>>();
            long size = 0;
            var root = topology.assembler();
            for (var item : inbox) {
                if (!(item instanceof Envelope row) || row.op() != event.op() || !needsDiscovery(row)
                        || batch.size() == NestSnapshotBatch.MAX_ROOTS) break;
                long bytes = PayloadBytes.of(row);
                if (!batch.isEmpty() && size + bytes > 8L * 1024 * 1024) break;
                if (!keys.add(NestKeys.stateKeyOf(row.after(), root.partitionKey(), root.mapName(), row.src(), "root identity"))) break;
                batch.add(row);
                size += bytes;
            }
            for (var row : batch) {
                staged.addLast(row);
                inbox.remove();
            }
            submit();
            return;
        }
    }

    private void submit() {
        if (timer == null) {
            // Acquire the handles on the Jet processor thread before starting the worker.
            var member = context.hazelcastInstance();
            var execution = member.getConfig().getJetConfig().isEnabled()
                    ? JetLiveExecution.current(member, context.jobId()) : java.util.OptionalLong.empty();
            timer = execution.isPresent() && execution.getAsLong() == context.executionId()
                    ? StageTimer.of(stage(), context, StageTimer.Publication.WORKER) : StageTimer.none(stage());
        }
        var batch = List.copyOf(staged);
        reading = new FutureTask<>(() -> {
            long started = timer.begin();
            try {
                return read(batch);
            } finally {
                timer.end(started);
            }
        });
        Thread.ofVirtual().name("nest-snapshot-lookup").start(reading);
    }

    private Wave read(List<Envelope> batch) {
        var roots = batch;
        var found = rows.read(roots);
        while (found.isEmpty()) {
            if (roots.size() == 1) throw new IllegalStateException("a single root requires a diagnosed result");
            roots = roots.subList(0, roots.size() / 2);
            found = rows.read(roots);
        }
        return assemble(topology, roots, found.orElseThrow(), rows);
    }

    static Wave assemble(NestTopology topology, List<Envelope> roots, List<NestBinding.SnapshotChild> observed,
            NestBinding.ReplicaSnapshotRows rows) {
        var children = new LinkedHashMap<Integer, List<Envelope>>();
        for (var child : observed) children.computeIfAbsent(child.inboundOrdinal(), k -> new ArrayList<>()).add(child.row());
        var levels = new LinkedHashMap<List<String>, List<Parent>>();
        var trees = new ArrayList<Tuple2<Envelope, Tree>>();
        var registrations = new ArrayList<Send>();
        var parents = new ArrayList<Parent>();
        var wave = UUID.randomUUID();
        for (var root : roots) {
            var tree = new Tree(wave, root.positions());
            parents.add(new Parent(root, tree, NestKeys.orderOf(root).seq() == SourceOrder.SNAPSHOT_SEQ));
            trees.add(Tuple2.tuple2(root, tree));
        }
        levels.put(List.of(), parents);
        for (var branch : rows.branches()) {
            var previous = levels.getOrDefault(branch.parentPath(), List.of());
            var matches = children.getOrDefault(branch.ordinal(), List.of());
            if (branch.lookup() != null) {
                references(topology, branch, previous, matches, rows.rowKey(branch.ordinal()), registrations);
            } else {
                levels.put(branch.edge().pathId(), elements(topology, branch, previous, matches, registrations));
            }
        }
        return new Wave(trees, registrations);
    }

    private static List<Parent> elements(NestTopology topology, NestTopology.Branch branch, List<Parent> parents,
            List<Envelope> matches, List<Send> registrations) {
        var edge = branch.edge();
        var namespace = topology.assembler().mapName();
        var byKey = new LinkedHashMap<List<Object>, Parent>();
        for (var parent : parents) byKey.put(NestKeys.stateKeyOf(parent.event().after(), branch.parentFields(),
                namespace, parent.event().src(), "parent identity"), parent);
        var next = new ArrayList<Parent>();
        var seen = new LinkedHashMap<ElementRef, Map<String, Object>>();
        var guard = NestLocalKey.of(topology, topology.streamAt(edge.pathId()));
        int output = branch.identity().isEmpty() ? 0 : topology.resolvers().indexOf(topology.vertexAt(edge.pathId())) + 1;
        for (var match : matches) {
            var row = match.after();
            var key = NestKeys.stateKeyOf(row, edge.keyFields(), namespace, match.src(), "parent link");
            var parent = byKey.get(key);
            if (parent == null) continue;
            var identity = branch.identity().isEmpty() ? null
                    : NestKeys.stateKeyOf(row, branch.identity(), namespace, match.src(), "resolver identity");
            var element = NestKeys.valuesOf(row, edge.elementKey(), namespace);
            var prior = seen.putIfAbsent(new ElementRef(edge.pathId(), key, element, null), row);
            if (prior != null) {
                if (guard != null) guard.requireSame(prior, null, row);
                continue;
            }
            var ref = new ElementRef(edge.pathId(), edge.pathId().size() == 1 ? null : key, element, identity);
            // A late CDC parent needs existing children and their routes. Discovery did not
            // consume another event on the child stream, so only a full load covers that position.
            parent.tree().elements().add(new NestElement(ref, row, NestKeys.orderOf(match),
                    parent.snapshot() ? match.positions() : Map.of()));
            next.add(new Parent(match, parent.tree(), parent.snapshot()));
            if (identity != null) registrations.add(new Send(output,
                    new Registration(identity, key, match.src(), match.position(), Map.of(), List.of(),
                            parent.tree().rootPositions())));
        }
        return next;
    }

    private static void references(NestTopology topology, NestTopology.Branch branch, List<Parent> parents,
            List<Envelope> matches, List<String> rowKey, List<Send> registrations) {
        var lookup = branch.lookup();
        var selected = new LinkedHashMap<List<Object>, Map<String, Object>>();
        for (var match : matches) {
            var key = NestKeys.valuesOf(match.after(), lookup.partitionKey(), lookup.mapName());
            var source = topology.sources().get(lookup.alias());
            lookup.checkSelection(selected.get(key), match.after(), rowKey,
                    source == null ? lookup.alias() : source.table());
            selected.put(key, match.after());
        }
        var referrers = new LinkedHashMap<List<Object>, List<List<Object>>>();
        for (var parent : parents) {
            var row = parent.event().after();
            var key = NestKeys.stateKeyOf(row, lookup.referenceFields(), lookup.mapName(),
                    parent.event().src(), "reference link", lookup.alternative());
            if (lookup.alternative() && key.contains(null)) continue;
            referrers.computeIfAbsent(key, k -> new ArrayList<>()).add(
                    NestKeys.stateKeyOf(row, lookup.referrerIdentity(), lookup.mapName(), parent.event().src(), "referrer"));
            parent.tree().references().computeIfAbsent(lookup.mapName(), k -> new LinkedHashMap<>())
                    .put(key, selected.getOrDefault(key, Map.of()));
        }
        int output = topology.resolvers().size() + 1 + topology.lookups().indexOf(lookup);
        referrers.forEach((key, referring) -> {
            var projection = lookup.selection(selected.getOrDefault(key, Map.of()), rowKey);
            registrations.add(new Send(output, new Registration(key, null, null, null, projection, referring, Map.of())));
        });
    }

    private boolean pump() {
        return failures.recording(this::drain);
    }

    private boolean drain() {
        if (reading != null) {
            if (!reading.isDone()) return false;
            try {
                wave = reading.get();
            } catch (ExecutionException failed) {
                if (failed.getCause() instanceof RuntimeException cause) throw cause;
                if (failed.getCause() instanceof Error cause) throw cause;
                throw new IllegalStateException(failed.getCause());
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                throw RootMoveAcks.unconfirmed(topology.assembler());
            }
            reading = null;
            started = System.nanoTime();
        }
        if (wave == null) return true;
        while (!pending.isEmpty() && receipts.take(pending.peekFirst())) pending.removeFirst();
        if (!pending.isEmpty() && (System.nanoTime() - started) / 1_000_000 >= deadlineMillis) {
            throw RootMoveAcks.unconfirmed(topology.assembler());
        }
        while (sent < wave.registrations().size() && pending.size() < 64) {
            var send = wave.registrations().get(sent);
            if (offering == null) offering = new Delivery(receipts.reserve(), send.registration());
            if (!tryEmit(send.ordinal(), offering)) return false;
            pending.addLast(offering.ticket());
            offering = null;
            sent++;
        }
        if (!pending.isEmpty()) return false;
        while (released < wave.roots().size()) {
            var row = wave.roots().get(released);
            if (groupReads && rows.writes() != null && row.f0().op() == Op.READ) {
                // Retry the same object after backpressure. On a partitioned edge every key must
                // still take its own route. Only the receiving assembler may group those fragments.
                if (sending == null) sending = NestSnapshotBatch.next(wave.roots(), released, singleOwner);
                if (!tryEmit(0, sending)) return false;
                released += sending.roots().size();
                sending = null;
            } else {
                if (!tryEmit(0, row)) return false;
                released++;
            }
        }
        for (int i = 0; i < released; i++) staged.removeFirst();
        wave = null;
        released = 0;
        sent = 0;
        if (!staged.isEmpty()) {
            submit();
            return false;
        }
        return true;
    }

    @Override public boolean tryProcess() { return pump(); }
    @Override public boolean complete() { return pump(); }
    @Override public boolean tryProcessWatermark(int ordinal, Watermark mark) { return pump() && tryEmit(mark); }
    @Override public boolean tryProcessWatermark(Watermark mark) { return true; }
    @Override public void close() {
        if (receipts != null) receipts.close();
        if (reading != null) reading.cancel(true);
    }
}
