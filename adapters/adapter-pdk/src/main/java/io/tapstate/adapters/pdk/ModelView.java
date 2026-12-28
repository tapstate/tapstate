package io.tapstate.adapters.pdk;

import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

/** Iteration follows the frozen discovery order and loads only the requested value. */
final class ModelView<T, V> extends AbstractMap<String, V> implements java.io.Serializable {
    @java.io.Serial private static final long serialVersionUID = 1L;
    // Keep the existing factory wire shape. No cache, supplier or connector is serialized.
    @java.io.Serial private Object writeReplace() {
        var values = new java.util.LinkedHashMap<>(this);
        return values.containsValue(null) ? java.util.Collections.unmodifiableMap(values) : Map.copyOf(values);
    }

    private final transient Map<String, Supplier<T>> entries;
    private final transient Function<T, V> project;

    ModelView(Map<String, Supplier<T>> entries, Function<T, V> project) {
        this.entries = entries;
        this.project = project;
    }

    @Override public V get(Object key) {
        var entry = entries.get(key);
        return entry == null ? null : project.apply(entry.get());
    }

    @Override public Set<String> keySet() { return java.util.Collections.unmodifiableSet(entries.keySet()); }
    @Override public boolean containsKey(Object key) { return entries.containsKey(key); }
    @Override public Set<Entry<String, V>> entrySet() {
        return new AbstractSet<>() {
            @Override public int size() { return entries.size(); }
            @Override public Iterator<Entry<String, V>> iterator() {
                var names = keySet().iterator();
                return new Iterator<>() {
                    @Override public boolean hasNext() { return names.hasNext(); }
                    @Override public Entry<String, V> next() {
                        String name = names.next();
                        return new SimpleImmutableEntry<>(name, get(name));
                    }
                };
            }
        };
    }
}
