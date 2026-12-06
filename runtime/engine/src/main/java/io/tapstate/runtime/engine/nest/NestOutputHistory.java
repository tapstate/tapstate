package io.tapstate.runtime.engine.nest;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.runtime.engine.EngineError;
import io.tapstate.runtime.engine.SettledPositions;
import io.tapstate.runtime.engine.nest.NestBinding.OutputTarget;
import java.io.Serializable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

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

    static NestOutputHistory fresh(List<OutputTarget> targets) {
        var initial = new LinkedHashMap<OutputTarget, Last>();
        for (var target : targets) initial.put(target, new Last(false, Map.of(), Map.of()));
        return new NestOutputHistory(VERSION, initial);
    }

    record Change(NestOutputHistory next, Envelope row) {}

    /** Direct destinations share the assembled row. Preserve the union of their previous key images. */
    Change emit(Envelope document, boolean visible) {
        var before = new LinkedHashMap<String, Object>();
        var next = new LinkedHashMap<OutputTarget, Last>();
        for (var entry : outputs.entrySet()) {
            var target = entry.getKey();
            var last = entry.getValue();
            if (last.visible()) before.putAll(last.values());
            var positions = new LinkedHashMap<>(last.positions());
            SettledPositions.fold(positions, document.positions());
            var values = visible ? values(target, document.src(), document.after()) : Map.<String, Object>of();
            next.put(target, new Last(visible, values, positions));
        }
        var history = new NestOutputHistory(VERSION, next);
        if (before.isEmpty()) return new Change(history, visible ? document : null);
        return new Change(history, new Envelope(visible ? Op.UPDATE : Op.DELETE, document.ts(), document.src(),
                before, visible ? document.after() : null, document.schema(), document.positions(),
                visible ? document.removed() : null));
    }
}
