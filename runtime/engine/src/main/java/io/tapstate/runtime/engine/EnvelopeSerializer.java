package io.tapstate.runtime.engine;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.StreamSerializer;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * How a change crosses a member boundary.
 *
 * <p><b>Nothing else can carry it.</b> A change is three row images and a map of chain positions, and a
 * row image is a map of names to whatever the source had there - so the zero-configuration mechanism
 * refuses it outright, for a field of type {@code Object} it has no way to plan for. Until this existed,
 * a graph spread over more than one member failed on its first event, at the edge carrying the root
 * stream, with a serialization error naming a type nobody had thought about. None of that is visible on
 * one member, where every partition is local and nothing is ever written for transport.
 *
 * <p><b>What travels is the wire form, never the object.</b> The op goes as its symbol and a position's
 * order as two numbers, so what crosses is strings and primitives whose meaning does not move when the
 * classes behind them do. Row images are written entry by entry with a leading count - {@code -1} for an
 * absent one - rather than as a map, so nothing here depends on which map implementation the row arrived
 * in; the values inside are the ordinary scalars the platform already carries.
 *
 * <p><b>This is a transport form and not a stored one.</b> No structure holds a change: they exist on the
 * edges between vertices and nowhere else, so what is written here reaches nothing that was written
 * before it. That is why it could be introduced without a migration, and why introducing one later would
 * be a different kind of change than it looks.
 */
public final class EnvelopeSerializer implements StreamSerializer<Envelope> {

    /** The type id for this serializer; must be unique across the platform's Hazelcast serialization config. */
    public static final int TYPE_ID = 10002;

    // Older readers reject events whose conditions or update evidence they cannot preserve.
    private static final String DELTA = "row-with-delta";
    private static final String GUARDED_DELETE = "delete-with-owner";
    private static final int ABSENT = -1;

    @Override
    public int getTypeId() {
        return TYPE_ID;
    }

    @Override
    public void write(ObjectDataOutput out, Envelope envelope) throws IOException {
        boolean delta = envelope.rowDelta() != null;
        String symbol = envelope.deleteOwnerFields().isEmpty() ? envelope.op().symbol() : GUARDED_DELETE;
        out.writeString(delta ? DELTA : symbol);
        if (delta) out.writeString(symbol);
        out.writeLong(envelope.ts());
        out.writeString(envelope.src());
        writeRow(out, envelope.before());
        writeRow(out, envelope.after());
        writeRow(out, envelope.schema());
        writePositions(out, envelope.positions());
        writeNames(out, envelope.removed());
        if (!envelope.deleteOwnerFields().isEmpty()) {
            writeNames(out, new LinkedHashSet<>(envelope.deleteOwnerFields()));
        }
        if (delta) {
            var evidence = envelope.rowDelta();
            out.writeString(evidence.stableKey());
            writeNames(out, new LinkedHashSet<>(evidence.assignments()));
            writeNames(out, new LinkedHashSet<>(evidence.removals()));
            out.writeBoolean(evidence.completeImages());
        }
    }

    @Override
    public Envelope read(ObjectDataInput in) throws IOException {
        String symbol = in.readString();
        boolean delta = DELTA.equals(symbol);
        if (delta) symbol = in.readString();
        boolean guarded = GUARDED_DELETE.equals(symbol);
        Op op = guarded ? Op.DELETE : Op.fromSymbol(symbol);
        long ts = in.readLong();
        String src = in.readString();
        Map<String, Object> before = readRow(in);
        Map<String, Object> after = readRow(in);
        Map<String, Object> schema = readRow(in);
        Map<String, ChainPosition> positions = readPositions(in);
        Set<String> removed = readNames(in);
        Envelope row = new Envelope(op, ts, src, before, after, schema, positions, removed);
        if (guarded) row = row.withDeleteOwnerFields(List.copyOf(readNames(in)));
        if (delta) row = row.withRowDelta(new io.tapstate.core.event.RowDelta(in.readString(),
                List.copyOf(readNames(in)), List.copyOf(readNames(in)), in.readBoolean()));
        return row;
    }

    /**
     * The names of fields the row no longer has. Written as plain strings with a leading count, like
     * everything else here: what a target is told to drop must not depend on the shape of a class.
     */
    private static void writeNames(ObjectDataOutput out, Set<String> names) throws IOException {
        if (names == null) {
            out.writeInt(ABSENT);
            return;
        }
        out.writeInt(names.size());
        for (String name : names) {
            out.writeString(name);
        }
    }

    private static Set<String> readNames(ObjectDataInput in) throws IOException {
        int size = in.readInt();
        if (size == ABSENT) {
            return Set.of();
        }
        Set<String> names = new LinkedHashSet<>();
        for (int i = 0; i < size; i++) {
            names.add(in.readString());
        }
        return names;
    }

    private static void writeRow(ObjectDataOutput out, Map<String, Object> row) throws IOException {
        if (row == null) {
            out.writeInt(ABSENT);
            return;
        }
        out.writeInt(row.size());
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            out.writeString(entry.getKey());
            out.writeObject(entry.getValue());
        }
    }

    private static Map<String, Object> readRow(ObjectDataInput in) throws IOException {
        int size = in.readInt();
        if (size == ABSENT) {
            return null;
        }
        Map<String, Object> row = new LinkedHashMap<>();
        for (int i = 0; i < size; i++) {
            String key = in.readString();
            row.put(key, in.readObject());
        }
        return row;
    }

    /**
     * Where the change sits on each chain it belongs to, written as its own numbers and token rather than
     * as an object. What a restart resumes from must not depend on the shape of a class.
     */
    private static void writePositions(ObjectDataOutput out, Map<String, ChainPosition> positions)
            throws IOException {
        if (positions == null) {
            out.writeInt(ABSENT);
            return;
        }
        out.writeInt(positions.size());
        for (Map.Entry<String, ChainPosition> entry : positions.entrySet()) {
            out.writeString(entry.getKey());
            ChainPosition position = entry.getValue();
            // An order may be absent - a position stamped with a token before its order was worked out
            // carries one and not the other - so it is written as present-or-not rather than as two
            // numbers that have to exist. Reading it off the object instead fails the job on the first
            // such change to cross a member boundary, at a serializer, with the row nowhere in the message.
            SourceOrder order = position.order();
            out.writeBoolean(order != null);
            if (order != null) {
                out.writeLong(order.epoch());
                out.writeLong(order.seq());
            }
            // A token is absent far more often than not, and the platform's string writer takes null.
            out.writeString(position.token());
        }
    }

    private static Map<String, ChainPosition> readPositions(ObjectDataInput in) throws IOException {
        int size = in.readInt();
        if (size == ABSENT) {
            return null;
        }
        Map<String, ChainPosition> positions = new LinkedHashMap<>();
        for (int i = 0; i < size; i++) {
            String chain = in.readString();
            SourceOrder order = in.readBoolean() ? new SourceOrder(in.readLong(), in.readLong()) : null;
            positions.put(chain, new ChainPosition(order, in.readString()));
        }
        return positions;
    }
}
