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
    private static final int FORMAT_VERSION = 1;

    static Map<String, Object> values(OutputTarget target, String stream, Map<String, Object> row) {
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
            // Both the decoder and the projection build a private, ordered image for
            // this Last. Take ownership before exposing it. Conflict values may be null.
            values = Collections.unmodifiableMap(values);
            positions = Map.copyOf(positions);
            if (visible == values.isEmpty()) throw new IllegalArgumentException("incomplete Nest output identity");
        }
    }

    NestOutputHistory {
        if (version != FORMAT_VERSION) throw new IllegalArgumentException("unsupported Nest output history");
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
        if (version != FORMAT_VERSION) throw new InvalidObjectException("unsupported Nest output history");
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

    static NestOutputHistory initialized(Map<OutputTarget, Last> outputs) {
        return new NestOutputHistory(FORMAT_VERSION, outputs);
    }

    static NestOutputHistory fresh(List<OutputTarget> targets) {
        var initial = new LinkedHashMap<OutputTarget, Last>();
        for (var target : targets) initial.put(target, new Last(false, Map.of(), Map.of()));
        return initialized(initial);
    }

    private static Last advance(OutputTarget target, Map<String, ChainPosition> positions, Envelope projected) {
        boolean visible = projected != null;
        var values = visible ? values(target, projected.src(), projected.after()) : Map.<String, Object>of();
        return new Last(visible, values, positions);
    }

    // A refresh usually carries one input. Keep the highest position without building
    // a mutable map when no other chain has to be merged.
    private static Map<String, ChainPosition> coverage(Map<String, ChainPosition> previous,
            Map<String, ChainPosition> arrived) {
        if (arrived.isEmpty()) return previous;
        if (arrived.size() == 1 && previous.size() <= 1) {
            var entry = arrived.entrySet().iterator().next();
            var position = entry.getValue();
            if (position.order() == null) return previous;
            var held = previous.get(entry.getKey());
            if (held != null && held.order().compareTo(position.order()) >= 0) return previous;
            if (held != null || previous.isEmpty()) return Map.of(entry.getKey(), position);
        }
        var positions = new LinkedHashMap<>(previous);
        SettledPositions.fold(positions, arrived);
        return Map.copyOf(positions);
    }

    record Change(NestOutputHistory next, Envelope row) {}

    /** Direct destinations share the assembled row. Preserve the union of their previous key images. */
    Change emit(NestVertex vertex, Envelope document, Envelope projected) {
        return emit(vertex, document, projected, document.positions());
    }

    Change emit(NestVertex vertex, Envelope document, Envelope projected, Map<String, ChainPosition> observed) {
        // Map ports rebuild the row without source positions. Coverage always belongs to
        // the assembled input, including on filter exit and when several inputs coalesce.
        var first = outputs.entrySet().iterator().next();
        var previous = first.getValue();
        var positions = coverage(previous.positions(), observed);
        Map<String, Object> before;
        Map<OutputTarget, Last> next;
        if (outputs.size() == 1) {
            before = previous.values();
            next = Map.of(first.getKey(), advance(first.getKey(), positions, projected));
        } else {
            before = new LinkedHashMap<>();
            next = new LinkedHashMap<>();
            // All writers receive one operation and one before image. A partial cutover or
            // conflicting identities cannot be resolved by choosing the last map entry.
            // Compare the old vectors, since folding in the new event can hide a gap.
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
                next.put(entry.getKey(), advance(entry.getKey(), positions, projected));
            }
        }
        var history = new NestOutputHistory(FORMAT_VERSION, next);
        if (before.isEmpty()) {
            if (projected == null || projected == document) return new Change(history, projected);
            return new Change(history, projected.withPositions(document.positions()));
        }
        boolean visible = projected != null;
        return new Change(history, new Envelope(visible ? Op.UPDATE : Op.DELETE, document.ts(), document.src(),
                before, visible ? projected.after() : null, document.schema(), document.positions(),
                visible ? projected.removed() : null));
    }
}
