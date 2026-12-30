package io.tapstate.runtime.engine.nest;

import io.tapstate.core.common.TapstateException;
import java.io.Serializable;
import java.util.List;
import java.util.Map;

/** The fast path already identifies the parent. A legacy slot may still hide distinct child rows. */
record NestLocalKey(String alias, String table, List<String> path, List<String> rowKey, List<String> elementKey)
        implements Serializable {
    static NestLocalKey of(NestTopology topology, NestStream stream) {
        if (stream.isRoot() || stream.relation().lookup() || stream.arrayKey() == null
                || stream.arrayKey().containsAll(stream.relation().rowKey())) return null;
        var source = topology.sources().get(stream.alias());
        return new NestLocalKey(stream.alias(), source == null ? stream.alias() : source.table(),
                stream.pathId(), stream.relation().rowKey(), stream.arrayKey());
    }

    void requireSame(Map<String, Object> held, Map<String, Object> before, Map<String, Object> next) {
        if (held == null || next == null) return;
        var previous = NestKeys.valuesOf(held, rowKey);
        var incoming = NestKeys.valuesOf(next, rowKey);
        if (previous.contains(null) || incoming.contains(null) || previous.equals(incoming)) return;
        if (before != null && previous.equals(NestKeys.valuesOf(before, rowKey))) return;
        throw new TapstateException(NestError.ELEMENT_KEY_COLLISION, Map.of("alias", alias, "table", table,
                "path", NestTopology.render(path), "fields", String.join(", ", elementKey)), null);
    }
}
