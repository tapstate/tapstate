package io.tapstate.core.dsl.aggregate;

import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;

import java.io.Serializable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * What one element of a level looks like once rendered, as far as its rollup fields may read it: its own
 * columns (with the fields its flat embeds merge in and the rollup fields its own child levels write), the
 * objects and arrays its references resolve to, and the gathered child embeds it carries.
 *
 * <p>{@code columnsKnown} says whether {@code columns} came from a discovered model. A model is a sample for
 * some sources, so a column it does not list is read as an untyped value rather than refused; a reference's
 * model, where one was discovered, is closed instead, so a misspelt reference column is refused when the
 * pipeline is applied rather than read as an absent value forever after.
 */
public record RollupScope(
        Map<String, ValueType> columns,
        boolean columnsKnown,
        Map<String, RollupScope> referenceObjects,
        Map<String, RollupScope> referenceArrays,
        Map<String, Boolean> gathered) implements Serializable {

    private static final long serialVersionUID = 1L;

    public RollupScope {
        columns = copy(columns);
        referenceObjects = copy(referenceObjects);
        referenceArrays = copy(referenceArrays);
        gathered = copy(gathered);
    }

    /** A scope with only columns, which is what a referenced row is. */
    public static RollupScope ofColumns(Map<String, ValueType> columns, boolean known) {
        return new RollupScope(columns, known, Map.of(), Map.of(), Map.of());
    }

    /** Collects the visible columns, paths and nested rollup results of one rendered element. */
    public static final class Element {
        private final Map<String, ValueType> columns;
        private final boolean known;
        private final Map<String, RollupScope> objects = new LinkedHashMap<>();
        private final Map<String, RollupScope> arrays = new LinkedHashMap<>();
        private final Map<String, Boolean> gathered = new LinkedHashMap<>();

        public Element(Map<String, ValueType> sourceColumns) {
            columns = new LinkedHashMap<>(sourceColumns);
            known = !columns.isEmpty();
        }

        public void addChild(Embed embed, Map<String, ValueType> types, boolean referenced) {
            addChild(embed, ofColumns(types, !types.isEmpty()), referenced);
        }

        public void addChild(Embed embed, RollupScope child, boolean referenced) {
            if (embed.as() == EmbedAs.FLAT) {
                child.columns().forEach(columns::putIfAbsent);
                objects.putAll(child.referenceObjects());
                arrays.putAll(child.referenceArrays());
                gathered.putAll(child.gathered());
            } else if (embed.path() != null) {
                boolean array = embed.as() == EmbedAs.ARRAY;
                if (referenced) (array ? arrays : objects).put(embed.path(), child);
                else gathered.put(embed.path(), array);
            }
        }

        public void addResult(String field, ValueType type) {
            columns.put(field, type);
        }

        public RollupScope build() {
            return new RollupScope(columns, known, objects, arrays, gathered);
        }
    }

    /** Whether {@code path} is where one of this element's references renders. */
    public boolean isReference(String path) {
        return referenceObjects.containsKey(path) || referenceArrays.containsKey(path);
    }

    private static <V> Map<String, V> copy(Map<String, V> map) {
        return map == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(map));
    }
}
