package io.tapstate.runtime.engine.nest;

import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.runtime.engine.OperatorMapCoordinates;
import io.tapstate.runtime.engine.ReplayFloor;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

/** Event-scoped withdrawal keys and their restartable, single-writer retirement queues. */
final class NestDeleteReplay {
    static final int BATCH = 16;
    static final long SWEEP_MILLIS = 1_000;
    private enum Purpose { WITHDRAWAL, RETIREMENT }
    private record Binding(String alias, List<String> path, String chain, Purpose purpose) {}
    private record Head(List<Object> first, List<Object> last, long count, List<Object> retiring) {
        static Head empty() { return new Head(List.of(), List.of(), 0, List.of()); }
        boolean pending() { return count != 0 || !retiring.isEmpty(); }
    }
    private final class Queue {
        final NestStream stream;
        final Purpose purpose;
        final String chain;
        final List<Object> prefix;
        final List<Object> address;
        Head head;
        boolean scheduled;
        boolean repair = true;
        Queue(NestStream stream, String chain, Purpose purpose) {
            this.stream = stream;
            this.purpose = purpose;
            this.chain = chain;
            var source = topology.sources().get(stream.alias());
            prefix = List.of(stream.alias(), source == null ? stream.alias() : source.table(),
                    OperatorMapCoordinates.path(stream.pathId()), chain);
            address = key(false, List.of());
        }
        Object nodeKey(List<Object> ref) {
            return key(true, ref);
        }
        private List<Object> key(boolean node, List<Object> ref) {
            var key = new ArrayList<Object>();
            // Members start with a string, existing withdrawal keys with a boolean.
            if (purpose == Purpose.RETIREMENT) key.add(0);
            key.add(node);
            key.addAll(prefix);
            key.addAll(ref);
            return Collections.unmodifiableList(key);
        }
        Head head() {
            if (head == null) {
                var stored = rows.load(address);
                if (stored == null) head = Head.empty();
                else {
                    var fields = stored.owner();
                    if (!chain.equals(stored.chain()) || fields.size() != 4 || stored.relation() != null)
                        throw unreadable();
                    head = new Head(tuple(fields.get(0)), tuple(fields.get(1)), number(fields.get(2)), tuple(fields.get(3)));
                    if (head.count() < 0 || (head.count() == 0) != head.first().isEmpty()
                            || head.first().isEmpty() != head.last().isEmpty()) throw unreadable();
                }
            }
            return head;
        }
        void save(Head next) {
            try {
                if (!next.pending()) rows.remove(address);
                else {
                    var ref = next.last().isEmpty() ? next.retiring() : next.last();
                    rows.save(address, new NestMember(chain, order(ref),
                            List.of(next.first(), next.last(), next.count(), next.retiring()), null));
                }
                head = next;
            } catch (RuntimeException failure) {
                head = null;
                repair = true;
                throw failure;
            }
        }
    }

    final class Event {
        private final Queue queue;
        private final List<Object> ref;
        private Event(Queue queue, List<Object> ref) { this.queue = queue; this.ref = ref; }
        Map<String, Object> read() {
            finishRetiring(queue);
            var node = rows.load(queue.nodeKey(ref));
            if (node == null) return null;
            checkNode(queue, ref, node);
            if (!ready(node)) publish(queue, ref, node);
            else if (!queue.head().pending()) throw unreadable();
            return node.relation();
        }
        Map<String, Object> protect(Map<String, Object> before) {
            var existing = read();
            if (existing != null) return existing;
            var head = queue.head();
            NestLimits.refuse(topology.assembler(), queue.prefix, head.count() + 1, limit);
            var node = new NestMember(queue.chain, order(ref), List.of(List.of(), false),
                    Collections.unmodifiableMap(new LinkedHashMap<>(before)));
            rows.save(queue.nodeKey(ref), node);
            publish(queue, ref, node);
            return node.relation();
        }
    }

    private final NestTopology topology;
    private final NestStore<NestMember> rows;
    private final long limit;
    private final boolean hasChainBindings;
    private final Map<Binding, Queue> queues = new LinkedHashMap<>();
    private final ArrayDeque<Queue> active = new ArrayDeque<>();

    NestDeleteReplay(NestTopology topology, NestStore<NestMember> rows, NestSettings settings,
            Map<Integer, String> aliases, Map<Integer, List<String>> chains) {
        this.topology = topology;
        this.rows = rows;
        hasChainBindings = !chains.isEmpty();
        limit = settings.pendingAllowedIn(topology.assembler().mapName());
        var bound = new LinkedHashMap<String, LinkedHashSet<String>>();
        aliases.forEach((ordinal, alias) -> bound.computeIfAbsent(alias, ignored -> new LinkedHashSet<>())
                .addAll(chains.getOrDefault(ordinal, List.of(alias))));
        for (var stream : topology.streams()) {
            for (var chain : bound.getOrDefault(stream.alias(), new LinkedHashSet<>())) {
                for (var purpose : Purpose.values()) {
                    var key = new Binding(stream.alias(), stream.pathId(), chain, purpose);
                    queues.computeIfAbsent(key, ignored -> new Queue(stream, chain, purpose));
                }
            }
        }
        // These keys come from the compiled bindings, never from a collection scan.
        for (var queue : queues.values()) if (queue.head().pending()) schedule(queue);
    }

    Event event(NestStream stream, Envelope event, List<Object> rowKey, List<Object> physical) {
        return event(stream, event, rowKey, physical, Purpose.WITHDRAWAL);
    }

    void indexTombstone(NestStream stream, Envelope event, List<Object> rowKey) {
        // Without a frontier a merged input exposes only its alias. Keep the tombstone
        // when its original chain has no bound queue. Never retire it on the alias's floor.
        if (!hasChainBindings && !stream.alias().equals(event.src())) return;
        event(stream, event, rowKey, List.of(), Purpose.RETIREMENT).protect(Map.of());
    }

    private Event event(NestStream stream, Envelope event, List<Object> rowKey, List<Object> physical, Purpose purpose) {
        var queue = queues.get(new Binding(stream.alias(), stream.pathId(), event.src(), purpose));
        if (queue == null) throw unreadable();
        var ref = new ArrayList<Object>();
        var position = NestKeys.orderOf(event);
        ref.add(position.epoch());
        ref.add(position.seq());
        ref.add(rowKey.size());
        ref.addAll(rowKey);
        ref.add(physical.size());
        ref.addAll(physical);
        return new Event(queue, Collections.unmodifiableList(ref));
    }

    boolean pending() { return !active.isEmpty(); }

    int sweep(ReplayFloor floor) {
        int budget = BATCH;
        int visits = Math.min(BATCH, active.size());
        while (visits-- > 0 && budget > 0) {
            var queue = active.removeFirst();
            queue.scheduled = false;
            if (finishRetiring(queue)) budget--;
            if (queue.repair) repairTail(queue);
            var safe = floor.of(queue.chain);
            while (budget > 0 && queue.head().count() > 0 && safe.isPresent()) {
                var head = queue.head();
                if (order(head.first()).compareTo(safe.get()) >= 0) break;
                var node = rows.load(queue.nodeKey(head.first()));
                if (node == null) throw unreadable();
                checkNode(queue, head.first(), node);
                if (!ready(node) || node.order().compareTo(safe.get()) >= 0) break;
                var next = next(node);
                queue.save(new Head(next, next.isEmpty() ? List.of() : head.last(), head.count() - 1, head.first()));
                finishRetiring(queue);
                budget--;
            }
            schedule(queue);
        }
        return BATCH - budget;
    }

    private void publish(Queue queue, List<Object> ref, NestMember node) {
        finishRetiring(queue);
        queue.repair = true;
        var head = queue.head();
        if (!head.last().equals(ref)) {
            NestLimits.refuse(topology.assembler(), queue.prefix, head.count() + 1, limit);
            if (!head.last().isEmpty()) {
                var tail = rows.load(queue.nodeKey(head.last()));
                if (tail == null) throw unreadable();
                checkNode(queue, head.last(), tail);
                if (!next(tail).isEmpty() && !next(tail).equals(ref)) throw unreadable();
                rows.save(queue.nodeKey(head.last()), withNext(tail, ref));
            }
            queue.save(new Head(head.first().isEmpty() ? ref : head.first(), ref, head.count() + 1, List.of()));
        }
        rows.save(queue.nodeKey(ref), new NestMember(node.chain(), node.order(), List.of(next(node), true), node.relation()));
        queue.repair = false;
        schedule(queue);
    }

    private void repairTail(Queue queue) {
        var head = queue.head();
        if (head.count() == 0) {
            queue.repair = false;
            return;
        }
        var tail = rows.load(queue.nodeKey(head.last()));
        if (tail == null) throw unreadable();
        checkNode(queue, head.last(), tail);
        var appended = next(tail);
        if (!appended.isEmpty()) {
            var node = rows.load(queue.nodeKey(appended));
            if (node == null) throw unreadable();
            checkNode(queue, appended, node);
            publish(queue, appended, node);
        } else if (!ready(tail)) publish(queue, head.last(), tail);
        queue.repair = false;
    }

    private boolean finishRetiring(Queue queue) {
        var head = queue.head();
        if (head.retiring().isEmpty()) return false;
        // The durable retiring pointer survives either removal. A later use of this key wins.
        var ref = head.retiring();
        var rowKey = ref.subList(3, 3 + (int) number(ref.get(2)));
        var address = NestMembership.address(topology.assembler(), queue.stream, rowKey);
        var member = rows.load(address);
        if (member != null && member.relation() == null && queue.chain.equals(member.chain())
                && member.order().equals(order(ref))) rows.remove(address);
        rows.remove(queue.nodeKey(ref));
        queue.save(new Head(head.first(), head.last(), head.count(), List.of()));
        return true;
    }

    private void schedule(Queue queue) {
        if (!queue.scheduled && queue.head != null && queue.head.pending()) {
            queue.scheduled = true;
            active.addLast(queue);
        }
    }

    private NestMember withNext(NestMember node, List<Object> next) {
        return new NestMember(node.chain(), node.order(), List.of(next, ready(node)), node.relation());
    }

    private void checkNode(Queue queue, List<Object> ref, NestMember node) {
        if (!queue.chain.equals(node.chain()) || !order(ref).equals(node.order()) || node.owner().size() != 2
                || node.relation() == null || !(node.owner().get(1) instanceof Boolean)) throw unreadable();
        tuple(node.owner().getFirst());
    }

    private List<Object> next(NestMember node) { return tuple(node.owner().getFirst()); }
    private static boolean ready(NestMember node) { return Boolean.TRUE.equals(node.owner().get(1)); }
    private SourceOrder order(List<Object> ref) {
        if (ref.size() < 2) throw unreadable();
        return new SourceOrder(number(ref.get(0)), number(ref.get(1)));
    }
    private long number(Object value) {
        if (!(value instanceof Number number)) throw unreadable();
        return number.longValue();
    }
    @SuppressWarnings("unchecked") private List<Object> tuple(Object value) {
        if (!(value instanceof List<?> ref)) throw unreadable();
        if (!ref.isEmpty()) {
            if (ref.size() < 4 || number(ref.get(2)) < 0 || number(ref.get(2)) > ref.size() - 4) throw unreadable();
            int physical = 3 + (int) number(ref.get(2));
            if (number(ref.get(physical)) != ref.size() - physical - 1
                    || ref.stream().anyMatch(component -> !NestStateKeys.supportsValue(component))) throw unreadable();
            number(ref.get(0));
            number(ref.get(1));
        }
        return (List<Object>) ref;
    }
    private io.tapstate.core.common.TapstateException unreadable() {
        return NestStateEncoding.unreadable(topology.assembler().mapName(), "delete-withdrawal");
    }
}
