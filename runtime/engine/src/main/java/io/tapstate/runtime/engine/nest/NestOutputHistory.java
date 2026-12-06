package io.tapstate.runtime.engine.nest;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.runtime.engine.EngineError;
import io.tapstate.runtime.engine.SettledPositions;
import io.tapstate.runtime.engine.nest.NestBinding.OutputTarget;
import java.io.IOException;
import java.io.InvalidObjectException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** One committed emission per physical destination. A pending render never advances this state. */
record NestOutputHistory(int version, Map<OutputTarget, Last> outputs) implements Serializable {
    private static final int VERSION = 1;

    private static Map<String, Object> values(OutputTarget target, String stream, Map<String, Object> row) {
        var selected = new LinkedHashMap<String, Object>();
        for (String field : target.key()) {
            Object value = row.get(field);
            if (ConvertedValue.unwrap(value) == null) {
                throw new TapstateException(EngineError.ROUTING_KEY_MISSING,
                        Map.of("node", target.node(), "stream", stream, "columns", String.join(", ", target.key())), null);
            }
            selected.put(field, value);
        }
        for (String field : target.conflicts()) {
            if (row.containsKey(field)) selected.put(field, row.get(field));
        }
        return selected;
    }

    record Last(boolean visible, Map<String, Object> values, Map<String, ChainPosition> positions)
            implements Serializable {
        Last {
            values = Collections.unmodifiableMap(new LinkedHashMap<>(values));
            positions = Map.copyOf(positions);
            if (visible == values.isEmpty()) throw new IllegalArgumentException("incomplete Nest output identity");
        }
    }

    NestOutputHistory {
        if (version != VERSION) throw new IllegalArgumentException("unsupported Nest output history");
        outputs = Map.copyOf(outputs);
        outputs.forEach((target, last) -> {
            if (last.visible() && !last.values().keySet().containsAll(target.key())) {
                throw new IllegalArgumentException("incomplete stored Nest key");
            }
        });
    }

    // Use the surrounding object stream for typed keys and tokens. Back-references reuse
    // values already in the root, and a common position vector is written only once.
    void writeTo(ObjectOutputStream out) throws IOException {
        out.writeByte(version);
        out.writeInt(outputs.size());
        Map<String, ChainPosition> previous = null;
        for (var entry : outputs.entrySet()) {
            var target = entry.getKey();
            var last = entry.getValue();
            out.writeObject(target.node());
            out.writeObject(target.table());
            out.writeObject(target.origin());
            writeFields(out, target.key());
            writeFields(out, target.conflicts());
            out.writeInt(last.values().size());
            for (var field : last.values().entrySet()) {
                out.writeObject(field.getKey());
                out.writeObject(field.getValue());
            }
            var positions = last.positions();
            if (positions.equals(previous)) {
                out.writeInt(-1);
                continue;
            }
            out.writeInt(positions.size());
            for (var position : positions.entrySet()) {
                out.writeObject(position.getKey());
                var point = position.getValue();
                out.writeLong(point.order().epoch());
                out.writeLong(point.order().seq());
                out.writeObject(point.token());
            }
            previous = positions;
        }
    }

    static NestOutputHistory readFrom(ObjectInputStream in, int version) throws IOException, ClassNotFoundException {
        if (version != VERSION) throw new InvalidObjectException("unsupported Nest output history");
        int count = readCount(in);
        if (count == 0) throw new InvalidObjectException("empty Nest output history");
        var outputs = new LinkedHashMap<OutputTarget, Last>();
        Map<String, ChainPosition> positions = null;
        for (int i = 0; i < count; i++) {
            var target = new OutputTarget((String) in.readObject(), (String) in.readObject(),
                    (String) in.readObject(), readFields(in), readFields(in));
            var values = new LinkedHashMap<String, Object>();
            int width = readCount(in);
            for (int j = 0; j < width; j++) values.put((String) in.readObject(), in.readObject());
            if (values.size() != width) throw new InvalidObjectException("duplicate Nest output field");
            int size = in.readInt();
            if (size >= 0) {
                var vector = new LinkedHashMap<String, ChainPosition>();
                for (int j = 0; j < size; j++) {
                    var chain = (String) in.readObject();
                    var order = new SourceOrder(in.readLong(), in.readLong());
                    vector.put(chain, new ChainPosition(order, (String) in.readObject()));
                }
                if (vector.size() != size) throw new InvalidObjectException("duplicate Nest output position");
                positions = Map.copyOf(vector);
            } else if (size != -1 || positions == null) {
                throw new InvalidObjectException("invalid Nest position reference");
            }
            // The Last invariant makes a zero-width image exactly the invisible state.
            if (outputs.put(target, new Last(width > 0, values, positions)) != null) {
                throw new InvalidObjectException("duplicate Nest output target");
            }
        }
        return new NestOutputHistory(version, outputs);
    }

    private static void writeFields(ObjectOutputStream out, List<String> fields) throws IOException {
        out.writeInt(fields.size());
        for (var field : fields) out.writeObject(field);
    }

    private static List<String> readFields(ObjectInputStream in) throws IOException, ClassNotFoundException {
        var fields = new ArrayList<String>();
        int count = readCount(in);
        for (int i = 0; i < count; i++) fields.add((String) in.readObject());
        return fields;
    }

    private static int readCount(ObjectInputStream in) throws IOException {
        int count = in.readInt();
        if (count < 0) throw new InvalidObjectException("negative Nest output count");
        return count;
    }

    static NestOutputHistory fresh(List<OutputTarget> targets) {
        var initial = new LinkedHashMap<OutputTarget, Last>();
        for (var target : targets) initial.put(target, new Last(false, Map.of(), Map.of()));
        return new NestOutputHistory(VERSION, initial);
    }

    private static Last advance(OutputTarget target, Map<String, ChainPosition> positions, Envelope document, boolean visible) {
        var values = visible ? values(target, document.src(), document.after()) : Map.<String, Object>of();
        return new Last(visible, values, positions);
    }

    record Change(NestOutputHistory next, Envelope row) {}

    /** Direct destinations share the assembled row. Preserve the union of their previous key images. */
    Change emit(NestVertex vertex, Envelope document, boolean visible) {
        var first = outputs.entrySet().iterator().next();
        var previous = first.getValue();
        var positions = new LinkedHashMap<>(previous.positions());
        SettledPositions.fold(positions, document.positions());
        Map<String, Object> before;
        Map<OutputTarget, Last> next;
        if (outputs.size() == 1) {
            before = previous.values();
            next = Map.of(first.getKey(), advance(first.getKey(), positions, document, visible));
        } else {
            before = new LinkedHashMap<>();
            next = new LinkedHashMap<>();
            // All writers receive one operation and one before image. A partial cutover or
            // conflicting identities cannot be resolved by choosing the last map entry.
            // Compare the old vectors, since folding in the new event can hide a gap.
            // Share the new immutable vector across all writers.
            var shared = Map.copyOf(positions);
            for (var entry : outputs.entrySet()) {
                var last = entry.getValue();
                if (last.visible() != previous.visible() || !last.positions().equals(previous.positions())) {
                    throw RootMoveAcks.unconfirmed(vertex);
                }
                for (var field : last.values().entrySet()) {
                    String name = field.getKey();
                    if (before.containsKey(name) && !Objects.equals(before.get(name), field.getValue())) {
                        throw RootMoveAcks.unconfirmed(vertex);
                    }
                    before.put(name, field.getValue());
                }
                next.put(entry.getKey(), advance(entry.getKey(), shared, document, visible));
            }
        }
        var history = new NestOutputHistory(VERSION, next);
        if (before.isEmpty()) return new Change(history, visible ? document : null);
        return new Change(history, new Envelope(visible ? Op.UPDATE : Op.DELETE, document.ts(), document.src(),
                before, visible ? document.after() : null, document.schema(), document.positions(),
                visible ? document.removed() : null));
    }
}
