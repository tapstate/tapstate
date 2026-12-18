package io.tapstate.runtime.engine;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.Inbox;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.Watermark;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.lifecycle.Stage;
import io.tapstate.core.lifecycle.Staged;
import io.tapstate.spi.sink.TargetKeyConstraints;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Orders moves before row-key fan-out, with one dispatcher receiving all CDC for a physical table. */
final class SinkLaneRouter extends AbstractProcessor implements Staged {
    private StageTimer timer = StageTimer.none(Stage.SINK);
    private static final int MAX_HELD = 32;
    private static final long ACK_TIMEOUT = TimeUnit.MINUTES.toNanos(5);
    private record Output(int ordinal, Object item) {}
    private static final class Pending {
        final SinkLaneClaims.Row row;
        final List<SinkLaneAcks.Ticket> fences = new ArrayList<>();
        final long started = System.nanoTime();
        SinkLaneAcks.Ticket applied;

        Pending(SinkLaneClaims.Row row) { this.row = row; }
    }

    private final Set<String> spread;
    private final Map<String, SinkLaneClaims> claims;
    private final List<SinkLaneClaims.Row> waiting = new ArrayList<>();
    private final List<Pending> active = new ArrayList<>();
    // Active moves and queued rows both block later claims, including transitive conflicts.
    private final Set<SinkLaneClaims.Key> blocked = new HashSet<>();
    private final Set<String> pendingTables = new HashSet<>();
    private final Set<String> orderedTables = new HashSet<>();
    private final ArrayDeque<Output> outbound = new ArrayDeque<>();
    private final LevelBounds bounds;
    private SinkLaneAcks replies;
    private PriorSinkWrites ordinary;
    // A confirmed move drained all preceding owners of its exact unique tuples. Keep only the
    // most recent proof, and expire it quickly when ordinary traffic resumes.
    private Set<SinkLaneClaims.Key> confirmedKeys = Set.of();
    private int ordinarySinceConfirmation;
    private boolean retryBound;
    private boolean boundsChanged;

    SinkLaneRouter(String node, Map<String, SinkTarget> targets, Map<String, TargetKeyConstraints> evidence,
            ChainAxes axes, Map<Integer, List<String>> chains) {
        this(node, targets, evidence, axes, chains, Set.of());
    }

    SinkLaneRouter(String node, Map<String, SinkTarget> targets, Map<String, TargetKeyConstraints> evidence,
            ChainAxes axes, Map<Integer, List<String>> chains, Set<String> assembledStreams) {
        spread = SinkRouter.spreadStreamsOf(targets);
        claims = SinkLaneClaims.prepare(node, targets, evidence, assembledStreams);
        bounds = axes == null ? null : new LevelBounds(chains, axes, this::lowestHeld);
    }

    @Override public Stage stage() { return Stage.SINK; }

    @Override protected void init(Processor.Context context) {
        timer = StageTimer.of(stage(), context);
        if (replies == null) openReplies(context.hazelcastInstance());
    }

    void openReplies(HazelcastInstance member) {
        replies = new SinkLaneAcks(member);
        ordinary = new PriorSinkWrites(member.getPartitionService());
    }

    @Override public void process(int ordinal, Inbox inbox) {
        long started = timer.begin();
        try {
            super.process(ordinal, inbox);
        } finally {
            timer.end(started);
        }
    }

    @Override public void close() {
        if (replies != null) replies.close();
    }

    @Override protected boolean tryProcess(int ordinal, Object item) {
        if (!pump()) return false;
        if (bounds != null && item instanceof SettledPositions) {
            // The writers can use this position only when the bound reaches it. Keep the bound below
            // pending moves while allowing later, unrelated rows to reach their writers.
            return send(SinkRouter.BY_KEY, item);
        }
        var deletion = item instanceof NestDeleteWrite guarded ? guarded : null;
        Object data = deletion == null ? item : deletion.row();
        if (!(data instanceof Envelope row) || row.op() == Op.DDL || row.op() == Op.READ) {
            return sendAfterReservations(item);
        }
        var domain = claims.get(row.src());
        if (domain == null) {
            confirmedKeys = Set.of();
            return send(SinkRouter.BY_KEY, item);
        }
        boolean reserve = deletion != null || domain.requiresReservation(row);
        // Key-stable updates remain plain rows on their usual writer edge.
        if (!reserve && !pendingTables.contains(domain.table())) {
            rememberOrdinary(domain, row);
            return send(SinkRouter.BY_KEY, row);
        }
        if (active.size() + waiting.size() >= MAX_HELD) return false;
        var candidate = domain.describe(row, reserve).withDeletion(deletion);
        if (!dispatch(candidate)) waiting.add(candidate);
        flush();
        return true;
    }

    private boolean sendAfterReservations(Object item) {
        if (!active.isEmpty() || !waiting.isEmpty()) return false;
        confirmedKeys = Set.of();
        int edge = item instanceof Envelope row && row.op() == Op.READ && spread.contains(row.src())
                ? SinkRouter.SPREAD : SinkRouter.BY_KEY;
        return send(edge, item);
    }

    private void rememberOrdinary(SinkLaneClaims domain, Envelope row) {
        domain.rememberOrdinary(row, ordinary);
        if (confirmedKeys.isEmpty()) return;
        if (++ordinarySinceConfirmation >= MAX_HELD || confirmedKeys.stream().anyMatch(key ->
                key.table().equals(domain.table()) && (key.mayMatch(row.before()) || key.mayMatch(row.after())))) {
            confirmedKeys = Set.of();
        }
    }

    private boolean reusableMove(SinkLaneClaims.Row row) {
        return row.event().op() == Op.UPDATE && !row.tableOrdered();
    }

    private boolean send(int edge, Object item) {
        if (!tryEmit(edge, item)) outbound.add(new Output(edge, item));
        return true;
    }

    private boolean flush() {
        while (!outbound.isEmpty()) {
            Output next = outbound.element();
            if (!tryEmit(next.ordinal(), next.item())) return false;
            outbound.remove();
        }
        return true;
    }

    private boolean pump() {
        if (retryBound && !bounds.release(this::emitBound)) return false;
        if (!flush()) return false;
        if (active.isEmpty()) return true;
        boolean released = false;
        for (var it = active.iterator(); it.hasNext();) {
            var move = it.next();
            if (move.applied != null && replies.take(move.applied)) {
                confirmedKeys = reusableMove(move.row) ? move.row.keys() : Set.of();
                ordinarySinceConfirmation = 0;
                it.remove();
                released = true;
                boundsChanged = true;
                continue;
            }
            if (System.nanoTime() - move.started >= ACK_TIMEOUT) throw SinkLaneAcks.unconfirmed();
            if (move.applied != null) continue;
            move.fences.removeIf(ticket -> {
                if (!replies.take(ticket)) return false;
                ordinary.confirmed(ticket);
                return true;
            });
            if (move.fences.isEmpty()) {
                move.applied = replies.reserve();
                enqueue(new SinkLaneCommand.Move(move.row.destination(), move.row.event(), move.applied, move.row.deletion()));
            }
        }
        // A fence only advances its own move. Other rows stay blocked until that move commits.
        if (released) reconsiderWaiting();
        return flush();
    }

    // Only a completed move can release claims. Between completions, check just the new row.
    private void reconsiderWaiting() {
        blocked.clear();
        pendingTables.clear();
        orderedTables.clear();
        for (var move : active) hold(move.row);
        waiting.removeIf(this::dispatch);
    }

    private boolean dispatch(SinkLaneClaims.Row row) {
        String table = row.table();
        if (orderedTables.contains(table) || (row.tableOrdered() && pendingTables.contains(table))
                || !Collections.disjoint(blocked, row.keys())) {
            hold(row);
            return false;
        }
        if (!row.reserved()) {
            rememberOrdinary(claims.get(row.event().src()), row.event());
            enqueue(row.event());
            boundsChanged = true;
            return true;
        }
        var move = new Pending(row);
        active.add(move);
        hold(row);
        if (reusableMove(row) && !confirmedKeys.isEmpty() && confirmedKeys.equals(row.keys())) {
            move.applied = replies.reserve();
            enqueue(new SinkLaneCommand.Move(row.destination(), row.event(), move.applied, row.deletion()));
            return true;
        }
        for (var lane : ordinary.fences(row)) {
            var ticket = replies.reserve();
            move.fences.add(ticket);
            ordinary.sent(lane, ticket);
            enqueue(new SinkLaneCommand.Fence(lane, ticket));
        }
        return true;
    }

    private void hold(SinkLaneClaims.Row row) {
        blocked.addAll(row.keys());
        pendingTables.add(row.table());
        if (row.tableOrdered()) orderedTables.add(row.table());
    }

    private void enqueue(Object item) {
        outbound.add(new Output(SinkRouter.BY_KEY, item));
    }

    private SourceOrder lowestHeld(String chain) {
        SourceOrder lowest = null;
        for (var row : waiting) lowest = lower(lowest, row.event(), chain);
        for (var move : active) lowest = lower(lowest, move.row.event(), chain);
        return lowest;
    }

    private static SourceOrder lower(SourceOrder floor, Envelope row, String chain) {
        var pos = row.positions().get(chain);
        if (pos == null || pos.order() == null) return floor;
        return floor == null || floor.compareTo(pos.order()) > 0 ? pos.order() : floor;
    }

    private boolean emitBound(Watermark mark) {
        retryBound = !tryEmit(mark);
        return !retryBound;
    }

    @Override public boolean tryProcess() {
        if (!pump()) return false;
        if (boundsChanged && bounds != null && !bounds.release(this::emitBound)) return false;
        boundsChanged = false;
        return true;
    }

    @Override public boolean tryProcessWatermark(int ordinal, Watermark mark) {
        return pump() && (bounds == null || bounds.advance(ordinal, mark, this::emitBound));
    }

    @Override public boolean tryProcessWatermark(Watermark mark) { return true; }

    @Override public boolean complete() {
        return tryProcess() && waiting.isEmpty() && active.isEmpty();
    }
}
