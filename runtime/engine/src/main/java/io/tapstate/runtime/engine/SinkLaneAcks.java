package io.tapstate.runtime.engine;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastInstanceAware;
import io.tapstate.core.common.TapstateException;
import java.io.Serializable;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;

/** Transient writer replies, addressed to the dispatcher that issued the command in this execution. */
final class SinkLaneAcks implements AutoCloseable {
    record Ticket(UUID member, UUID mailbox, long sequence) implements Serializable {
        boolean sameOwner(Ticket other) {
            return member.equals(other.member) && mailbox.equals(other.mailbox);
        }
    }

    private final HazelcastInstance member;
    private final UUID mailbox = UUID.randomUUID();
    private final Map<Long, Boolean> replies = new ConcurrentHashMap<>();
    private long next;

    SinkLaneAcks(HazelcastInstance member) {
        this.member = member;
        member.getUserContext().put(key(mailbox), this);
    }

    Ticket reserve() {
        replies.put(++next, false);
        return new Ticket(member.getCluster().getLocalMember().getUuid(), mailbox, next);
    }

    boolean take(Ticket ticket) {
        return replies.remove(ticket.sequence(), true);
    }

    static void acknowledge(HazelcastInstance member, List<Ticket> tickets) {
        var owner = tickets.getFirst();
        var receiver = member.getCluster().getMembers().stream().filter(m -> m.getUuid().equals(owner.member()))
                .findFirst().orElseThrow(SinkLaneAcks::unconfirmed);
        if (receiver.localMember()) {
            deliver(member, tickets);
        } else {
            try {
                member.getExecutorService("tapstate-sink-lanes").submitToMember(new Delivery(tickets), receiver);
            } catch (com.hazelcast.core.HazelcastException | java.util.concurrent.RejectedExecutionException error) {
                throw new TapstateException(EngineError.KEY_MOVE_WRITE_UNCONFIRMED,
                        Map.of("expected", tickets.size(), "accepted", "unknown"), error);
            }
        }
    }

    static TapstateException unconfirmed() {
        return new TapstateException(EngineError.KEY_MOVE_WRITE_UNCONFIRMED,
                Map.of("expected", 1, "accepted", "unknown"), null);
    }

    private static String key(UUID id) { return SinkLaneAcks.class.getName() + "." + id; }

    private static boolean deliver(HazelcastInstance member, List<Ticket> tickets) {
        var owner = tickets.getFirst();
        if (!(member.getUserContext().get(key(owner.mailbox())) instanceof SinkLaneAcks inbox)) return false;
        // A late reply cannot recreate a consumed ticket or acknowledge a different execution.
        boolean delivered = true;
        for (var ticket : tickets) {
            if (!owner.sameOwner(ticket) || inbox.replies.replace(ticket.sequence(), true) == null) delivered = false;
        }
        return delivered;
    }

    @Override public void close() {
        member.getUserContext().remove(key(mailbox), this);
        replies.clear();
    }

    private static final class Delivery implements Callable<Boolean>, HazelcastInstanceAware, Serializable {
        private final List<Ticket> tickets;
        private transient HazelcastInstance member;
        Delivery(List<Ticket> tickets) { this.tickets = tickets; }
        @Override public void setHazelcastInstance(HazelcastInstance member) { this.member = member; }
        @Override public Boolean call() { return deliver(member, tickets); }
    }
}
