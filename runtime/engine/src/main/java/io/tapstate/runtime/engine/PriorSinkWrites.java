package io.tapstate.runtime.engine;

import com.hazelcast.partition.PartitionService;
import java.util.BitSet;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/** A bounded record of which writer partitions may still own earlier ordinary upserts.
 * Hash collisions can add a fence. A matching value is retained until a writer confirms its prefix.
 */
final class PriorSinkWrites {
    private static final int BITS = 8192;
    private final PartitionService partitions;
    private final Map<Integer, Prefix> recent = new HashMap<>();
    private final Map<SinkLaneAcks.Ticket, Receipt> pending = new HashMap<>();
    private record Receipt(int partition, Prefix prefix, long version) {}

    static final class Prefix {
        private final String lane;
        private final BitSet bits = new BitSet();
        private long version;

        Prefix(String lane) { this.lane = lane; }

        void add(int hash) {
            bits.set(first(hash));
            bits.set(second(hash));
        }

        private boolean contains(int hash) {
            return bits.get(first(hash)) && bits.get(second(hash));
        }

        private boolean mayOwn(SinkLaneClaims.Row row) {
            if (row.tableOrdered() && contains(row.table().hashCode())) return true;
            for (var key : row.keys()) {
                if (contains(key.fingerprint())) return true;
            }
            return false;
        }

        private static int first(int hash) {
            return (hash ^ (hash >>> 16)) & (BITS - 1);
        }

        private static int second(int hash) {
            int mixed = Integer.rotateLeft(hash * 0x9e3779b9, 13);
            return first(mixed);
        }
    }

    PriorSinkWrites(PartitionService partitions) { this.partitions = partitions; }

    Prefix append(String lane) {
        int partition = partition(lane);
        var prefix = recent.computeIfAbsent(partition, ignored -> new Prefix(lane));
        prefix.version++;
        return prefix;
    }

    Set<String> fences(SinkLaneClaims.Row row) {
        var fences = new LinkedHashSet<>(row.fences());
        if (recent.isEmpty()) return fences;
        var covered = new java.util.HashSet<Integer>();
        fences.forEach(lane -> covered.add(partition(lane)));
        for (var entry : recent.entrySet()) {
            if (covered.contains(entry.getKey())) continue;
            var prefix = entry.getValue();
            if (prefix.mayOwn(row)) fences.add(prefix.lane);
        }
        return fences;
    }

    void sent(String lane, SinkLaneAcks.Ticket ticket) {
        if (recent.isEmpty()) return;
        int partition = partition(lane);
        var prefix = recent.get(partition);
        if (prefix != null) pending.put(ticket, new Receipt(partition, prefix, prefix.version));
    }

    void confirmed(SinkLaneAcks.Ticket ticket) {
        var receipt = pending.remove(ticket);
        if (receipt == null) return;
        var prefix = recent.get(receipt.partition());
        if (prefix == receipt.prefix() && prefix.version == receipt.version()) recent.remove(receipt.partition());
    }

    private int partition(String lane) { return partitions.getPartition(lane).getPartitionId(); }
}
