package io.tapstate.runtime.engine.nest;

import com.hazelcast.jet.datamodel.Tuple2;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.DataSerializable;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.PayloadBytes;
import io.tapstate.runtime.engine.nest.NestSnapshotProcessor.Tree;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** A transport unit for root reads already protected by the registration barrier. */
final class NestSnapshotBatch implements DataSerializable {
    static final int MAX_ROOTS = 16;
    // Share the input allowance between the two slots of each producer-to-consumer queue.
    static final long MAX_BYTES = 4L * 1024 * 1024;

    private final List<Tuple2<Envelope, Tree>> roots = new ArrayList<>();
    private long bytes;
    private boolean more;

    public NestSnapshotBatch() {}

    static NestSnapshotBatch next(List<Tuple2<Envelope, Tree>> wave, int offset, boolean singleOwner) {
        var batch = new NestSnapshotBatch();
        for (int i = offset; i < wave.size() && batch.roots.size() < MAX_ROOTS; i++) {
            var row = wave.get(i);
            long weight = weight(row);
            if (!batch.roots.isEmpty() && weight > MAX_BYTES - batch.bytes) break;
            batch.roots.add(row);
            batch.bytes += weight;
            if (!singleOwner) break;
        }
        // Only independent roots from one observation can meet again after key routing.
        batch.more = !singleOwner && offset + 1 < wave.size() && batch.bytes < MAX_BYTES;
        return batch;
    }

    private static long weight(Tuple2<Envelope, Tree> row) {
        long size = PayloadBytes.of(row.f0());
        for (var element : row.f1().elements()) size += PayloadBytes.ofRow(element.fields());
        for (var slot : row.f1().references().values()) {
            for (var fields : slot.values()) size += PayloadBytes.ofRow(fields);
        }
        return size;
    }

    List<Tuple2<Envelope, Tree>> roots() { return roots; }
    Envelope first() { return roots.getFirst().f0(); }
    boolean more() { return more; }

    boolean canAppend(NestSnapshotBatch next) {
        return more && roots.size() + next.roots.size() <= MAX_ROOTS && next.bytes <= MAX_BYTES - bytes
                && roots.getFirst().f1().wave().equals(next.roots.getFirst().f1().wave());
    }

    void append(NestSnapshotBatch next) {
        roots.addAll(next.roots);
        bytes += next.bytes;
        more = next.more && roots.size() < MAX_ROOTS && bytes < MAX_BYTES;
    }

    @Override public void writeData(ObjectDataOutput out) throws IOException {
        out.writeBoolean(more);
        out.writeInt(roots.size());
        for (var root : roots) {
            out.writeObject(root.f0());
            out.writeObject(root.f1());
        }
    }

    @Override public void readData(ObjectDataInput in) throws IOException {
        more = in.readBoolean();
        int size = in.readInt();
        if (size < 1 || size > MAX_ROOTS) throw new IOException("Invalid prepared root count");
        for (int i = 0; i < size; i++) {
            Tuple2<Envelope, Tree> row = Tuple2.tuple2(in.readObject(), in.readObject());
            bytes += weight(row);
            roots.add(row);
        }
    }
}
