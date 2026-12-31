package io.tapstate.adapters.pdk;

import io.tapdata.entity.schema.value.TapValue;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;

/**
 * Per-image provenance survives the PDK's in-place conversion of custom containers.
 * Closing restores temporary host writes and releases bookkeeping; the portable row stays readable.
 */
final class PdkSourceRow extends LinkedHashMap<String, Object> implements AutoCloseable {
    private static final long serialVersionUID = 1L;
    private transient Map<Object, Object> originals;
    private transient Map<Object, Object> payloads;
    private transient Map<Object, Copy> copies;
    private transient Map<TapValue<?, ?>, Object> fallbacks;
    private transient Map<Object, Object> registeredContainers;
    private transient Map<Object, Map<Object, Replacement>> replacedBoxes;
    private transient Map<Object, Map<?, ?>> driverEntries;
    private transient Map<TapValue<?, ?>, TapValue<?, ?>> latestResults;
    private transient Map<TapValue<?, ?>, TapValue<?, ?>> resultSources;
    private transient Map<Object, Refreshed> refreshedBoxes;
    private transient List<Runnable> restorations;
    private transient BiFunction<Object, String, Object> refresh;
    private transient int revision;
    private transient String field;
    private transient Object view;
    private transient List<Read> reads;

    PdkSourceRow(Map<String, Object> row) {
        super(row);
    }

    void converted(Object value, Object original) {
        if (originals == null) originals = new IdentityHashMap<>();
        originals.put(value, original);
        if (value instanceof TapValue<?, ?> tap && PdkValueConversions.containerFactory(tap) != null) {
            rememberPayload(tap);
        }
    }

    void rememberPayload(TapValue<?, ?> box) {
        if (payloads == null) payloads = new IdentityHashMap<>();
        payloads.put(box, PdkValueConversions.payloadValue(box));
    }

    // A later edit belongs to the last occurrence of a reused codec box.
    void returnedBox(TapValue<?, ?> source, TapValue<?, ?> result) {
        if (latestResults == null) {
            latestResults = new IdentityHashMap<>();
            resultSources = new IdentityHashMap<>();
        }
        var previous = latestResults.put(source, result);
        if (previous != null) resultSources.remove(previous);
        resultSources.put(result, source);
        rememberPayload(source);
    }

    void fallback(TapValue<?, ?> box) {
        if (fallbacks == null) fallbacks = new IdentityHashMap<>();
        fallbacks.putIfAbsent(box, box.getOriginValue());
    }

    // A bare reference needs its codec result. Inside the box, traverse only the payload.
    void registeredContainer(Object payload, Object wrapper, Map<?, ?> before) {
        if (registeredContainers == null) registeredContainers = new IdentityHashMap<>();
        registeredContainers.put(payload, wrapper);
        // A shallow copy can move a temporarily unboxed value. Reserve unchanged
        // positions first so a bare sibling sharing the exact object stays bare.
        if (replacedBoxes == null || copies == null || !(wrapper instanceof TapValue<?, ?> tap)) return;
        var result = returnedPayload(tap);
        var entries = replacedBoxes.get(payload);
        var copy = copies.get(result);
        if (entries == null || copy == null || result == payload) return;
        if (!(payload instanceof List<?> && (result instanceof List<?> || result instanceof Object[])
                || payload instanceof Map<?, ?> && result instanceof Map<?, ?>)) return;
        var slots = copy.slots();
        var moved = new IdentityHashMap<Object, ArrayDeque<Replacement>>();
        entries.forEach((key, entry) -> {
            if (slots.containsKey(key) && slots.get(key) == entry.value())
                rememberReplacedBox(result, key, entry.box(), entry.value());
            else moved.computeIfAbsent(entry.value(), ignored -> new ArrayDeque<>()).add(entry);
        });
        if (moved.isEmpty()) return;
        slots.forEach((key, value) -> {
            if (before.containsKey(key) && before.get(key) == value) return;
            var matches = moved.get(value);
            if (matches != null && !matches.isEmpty())
                rememberReplacedBox(result, key, matches.removeFirst().box(), value);
        });
    }

    private static Object returnedPayload(TapValue<?, ?> tap) {
        Object value = tap.getValue();
        while (value instanceof TapValue<?, ?> nested && PdkValueConversions.containerFactory(nested) != null)
            value = nested.getValue();
        return value;
    }

    // A reused output container still represents a new occurrence of each numeric view.
    Object returnedMember(Object item) {
        if (latestResults != null && item instanceof TapValue<?, ?> copy
                && original(item, null) instanceof TapValue<?, ?> source && latestResults.containsKey(source)
                && PdkValueConversions.payloadValue(copy) instanceof Number) return source;
        return item;
    }

    Object registeredResult(Object value) {
        return registeredContainers == null ? value : registeredContainers.getOrDefault(value, value);
    }

    boolean replacedPayload(Object value) {
        return value instanceof TapValue<?, ?> tap && payloads != null && payloads.containsKey(tap)
                && payloads.get(tap) != PdkValueConversions.payloadValue(tap);
    }

    // Traversing a box's children does not run a codec for the payload itself.
    void container(Object payload, Object result) {
        if (copies == null) copies = new IdentityHashMap<>();
        // Even an initially empty source can gain members in a sibling codec.
        var source = new Copy(payload, result);
        if (payload != result) {
            converted(result, original(payload, payload));
            var target = new Copy(result, result);
            copies.put(result, target);
            // A codec can create this container, leaving no input column to supply
            // the original boxes when the copied children are read back.
            if ((fallbacks != null || payloads != null) && source.values().size() == target.values().size()
                    && source.keys().equals(target.keys())) {
                for (int i = 0; i < source.values().size(); i++) {
                    var previous = source.values().get(i);
                    var next = target.values().get(i);
                    if (previous != next)
                        rememberReplacedBox(result, source.keys().isEmpty() ? i : source.keys().get(i), previous, next);
                }
            }
        }
        copies.put(payload, source);
    }

    private record Copy(List<?> keys, List<?> values, Object result) {
        Copy(Object source, Object result) {
            this(source instanceof Map<?, ?> map ? new ArrayList<>(map.keySet()) : List.of(),
                    members(source), result);
        }

        Map<Object, Object> slots() {
            var slots = new LinkedHashMap<Object, Object>();
            for (int i = 0; i < values.size(); i++) slots.put(keys.isEmpty() ? i : keys.get(i), values.get(i));
            return slots;
        }

        boolean unchanged(Object source) {
            if (source instanceof Map<?, ?> map) {
                return identical(keys, map.keySet()) && identical(values, map.values());
            }
            if (source instanceof Collection<?> items) return identical(values, items);
            return identical(values, java.util.Arrays.asList((Object[]) source));
        }

        private static boolean identical(List<?> before, Collection<?> current) {
            if (before.size() != current.size()) return false;
            int index = 0;
            for (Object item : current) if (item != before.get(index++)) return false;
            return true;
        }
    }

    private static List<?> members(Object value) {
        if (value instanceof Map<?, ?> map) return new ArrayList<>(map.values());
        if (value instanceof Collection<?> items) return new ArrayList<>(items);
        return java.util.Arrays.asList(((Object[]) value).clone());
    }

    // A later codec can edit either the original container or the converted copy.
    // Revisit edits to the original without re-running codecs on retained members.
    Object revisit(Object payload) {
        if (copies == null) return payload;
        Object source = original(payload, payload);
        if (copies.containsKey(source)) payload = source;
        var copy = copies.get(payload);
        if (copy == null) return payload;
        var latest = current(payload);
        if (copy.unchanged(payload)) return latest;
        var replacements = replacedBoxes == null ? null : replacedBoxes.get(payload);
        if (replacements != null) followMoves(payload, copy.slots());
        // A codec may return different results for repeated occurrences of one input.
        var retained = new IdentityHashMap<Object, ArrayDeque<Integer>>();
        var items = members(latest);
        // Reserve surviving keys and positions before assigning moved occurrences by identity.
        var now = payload instanceof Map<?, ?> ? List.of() : members(payload);
        var kept = new LinkedHashMap<Object, Object>();
        var keys = latest instanceof Map<?, ?> map ? map.keySet().iterator() : null;
        for (int i = 0; i < items.size(); i++) {
            var item = items.get(i);
            var input = original(item, item);
            if (keys != null && payload instanceof Map<?, ?> map) {
                var key = keys.next();
                if (map.containsKey(key) && (map.get(key) == input || map.get(key) == item)) {
                    kept.put(key, item);
                    continue;
                }
            }
            if (i < now.size() && (now.get(i) == input || now.get(i) == item)) {
                kept.put(i, item);
                continue;
            }
            retained.computeIfAbsent(input, ignored -> new ArrayDeque<>()).add(i);
        }
        java.util.function.Function<Object, Object> next = value -> {
            var slots = retained.get(value);
            return slots == null || slots.isEmpty() ? value : items.get(slots.removeFirst());
        };
        Object refreshed;
        if (payload instanceof Map<?, ?> map) {
            var result = new LinkedHashMap<>();
            map.forEach((key, value) -> result.put(key, kept.containsKey(key) ? kept.get(key) : next.apply(value)));
            refreshed = result;
        } else {
            var result = new ArrayList<>(now.size());
            for (int i = 0; i < now.size(); i++) result.add(kept.containsKey(i) ? kept.get(i) : next.apply(now.get(i)));
            refreshed = payload instanceof Object[] ? result.toArray() : result;
        }
        container(latest, refreshed);
        if (replacements != null) replacedBoxes.put(refreshed, new LinkedHashMap<>(replacements));
        copies.put(payload, new Copy(payload, refreshed));
        return refreshed;
    }

    void onRefresh(BiFunction<Object, String, Object> refresh) {
        if (copies != null || payloads != null || fallbacks != null) this.refresh = refresh;
    }

    private static Object input(TapValue<?, ?> box) {
        Object payload = PdkValueConversions.payloadValue(box);
        return payload == null ? box.getOriginValue() : payload;
    }

    private record Read(String field, Object view, Object source, Object snapshot, int revision) {
        boolean changed() {
            return source instanceof TapValue<?, ?> box
                    ? input(box) != snapshot : !((Copy) snapshot).unchanged(source);
        }
    }

    // Only a refresh can introduce new codec calls during carry. Rebuild affected
    // fields from their converted views, never from already portable values.
    void carryFields(BiFunction<String, Object, Object> carry) {
        if (refresh == null) {
            replaceAll(carry);
            return;
        }
        reads = new ArrayList<>();
        BiFunction<String, Object, Object> visit = (key, value) -> {
            field = key;
            view = value;
            return carry.apply(key, value);
        };
        replaceAll(visit);
        // An acyclic chain can reach each observed input once. A codec that
        // keeps changing the row must not spin or publish a stale image.
        int remaining = reads.size();
        int checked = 0;
        while (checked != revision) {
            checked = revision;
            var changed = new LinkedHashMap<String, Object>();
            for (var read : reads) {
                if (read.revision() != revision && read.changed()) changed.put(read.field(), read.view());
            }
            if (changed.isEmpty()) return;
            if (remaining-- == 0) throw new java.util.ConcurrentModificationException();
            reads.removeIf(read -> changed.containsKey(read.field()));
            changed.forEach((key, value) -> put(key, visit.apply(key, value)));
        }
    }

    private void observe(Object source) {
        if (source instanceof TapValue<?, ?> box) {
            reads.add(new Read(field, view, box, input(box), revision));
        } else if (copies != null) {
            var copy = copies.get(source);
            if (copy != null) reads.add(new Read(field, view, source, copy, revision));
        }
    }

    // A sibling codec can edit a source without returning it. Recheck copies reached
    // by the final image, running child conversion only for a changed payload.
    Object current(Object value, Object original, String path) {
        if (refresh == null) return value;
        var resolved = resolve(value, original, path);
        observe(original);
        if (resolved != original) observe(resolved);
        if (resultSources != null) {
            var source = resultSources.get(value);
            if (source != null && source != original && source != resolved) observe(source);
        }
        return resolved;
    }

    private Object resolve(Object value, Object original, String path) {
        // An outer fallback may keep referring to a box whose own origin changed.
        Object link = original;
        while (fallbacks != null && link instanceof TapValue<?, ?> box && fallbacks.containsKey(box)) {
            link = fallbacks.get(box);
            if (box.getValue() != null || link != box.getOriginValue()) return refreshBox(box, path);
            observe(link);
        }
        if (needsRefresh(value)) return refreshBox(value, path);
        if (resultSources != null && needsRefresh(resultSources.get(value)))
            return refreshBox(resultSources.get(value), path);
        // A copied child of a returned container can also refer to the same box
        // through its original slot. Only the latest occurrence follows edits.
        if (needsRefresh(link) && (latestResults == null || !latestResults.containsKey(link)
                || original(value, null) != link)) return refreshBox(link, path);
        if (!(value instanceof Map<?, ?> || value instanceof Collection<?> || value instanceof Object[])) return value;
        var previous = current(value);
        // Revisit checks the original. A separate converted copy still needs its own check.
        var checked = copies != null && previous == value && original(value, value) == value ? copies.get(value) : null;
        var latest = revisit(value);
        var snapshot = copies == null ? null : copies.get(latest);
        if (previous == latest && (snapshot == null || snapshot == checked || snapshot.unchanged(latest))) return previous;
        // A child codec can edit the original container during this refresh.
        observe(original(value, value));
        revision++;
        var result = refresh.apply(latest, path);
        container(latest, result);
        return result;
    }

    private boolean needsRefresh(Object value) {
        return replacedPayload(value) || refreshedBoxes != null && refreshedBoxes.containsKey(value);
    }

    private record Refreshed(Object payload, Object result) {}

    private Object refreshBox(Object value, String path) {
        if (refreshedBoxes == null) refreshedBoxes = new IdentityHashMap<>();
        var box = (TapValue<?, ?>) value;
        Object payload = input(box);
        var cached = refreshedBoxes.get(box);
        if (cached != null && cached.payload() == payload) return cached.result();
        // A child codec can replace this very payload while converting it.
        reads.add(new Read(field, view, box, payload, revision));
        revision++;
        var result = refresh.apply(value, path);
        refreshedBoxes.put(box, new Refreshed(payload, result));
        return result;
    }

    Object current(Object value) {
        while (copies != null) {
            var copy = copies.get(value);
            if (copy == null || copy.result() == value) break;
            value = copy.result();
        }
        return value;
    }

    boolean wasConverted(Object value) {
        return originals != null && originals.containsKey(value);
    }

    Object original(Object value, Object fallback) {
        return wasConverted(value) ? originals.get(value) : fallback;
    }

    // The same unboxed value may be shared by unrelated fields or distinct empty boxes.
    private record Replacement(Object box, Object value) {}

    void rememberReplacedBox(Object parent, Object key, Object previous, Object converted) {
        if (previous instanceof TapValue<?, ?> box
                && (payloads != null && payloads.containsKey(box) || fallbacks != null && fallbacks.containsKey(box))) {
            if (replacedBoxes == null) replacedBoxes = new IdentityHashMap<>();
            replacedBoxes.computeIfAbsent(parent, ignored -> new LinkedHashMap<>())
                    .put(key, new Replacement(box, converted));
        }
    }

    // Remember unchanged siblings too. A bare number can be the very same object as a fallback.
    Map<?, ?> beforeCodec(Object parent) {
        if (replacedBoxes == null || !replacedBoxes.containsKey(parent)) return Map.of();
        var snapshot = parent instanceof Map<?, ?> map ? new LinkedHashMap<>(map) : indexed(parent);
        if (driverEntries == null) driverEntries = new IdentityHashMap<>();
        driverEntries.put(parent, snapshot);
        return snapshot;
    }

    private static Map<Integer, Object> indexed(Object parent) {
        var slots = new LinkedHashMap<Integer, Object>();
        var items = parent instanceof Collection<?> collection ? collection : java.util.Arrays.asList((Object[]) parent);
        for (Object item : items) slots.put(slots.size(), item);
        return slots;
    }

    // A registered codec can rename a key or reorder a list after the host unboxes a child.
    void followMoves(Object parent, Map<?, ?> before) {
        if (driverEntries != null && driverEntries.containsKey(parent)) followMoves(parent, before, null);
    }

    @SuppressWarnings("unchecked")
    private void followMoves(Object parent, Map<?, ?> before, Copy snapshot) {
        var entries = replacedBoxes.get(parent);
        var after = parent instanceof Map<?, ?> map ? map : indexed(parent);
        var moved = new IdentityHashMap<Object, ArrayDeque<Replacement>>();
        entries.entrySet().removeIf(entry -> {
            var replacement = entry.getValue();
            if (after.containsKey(entry.getKey()) && after.get(entry.getKey()) == replacement.value()) return false;
            moved.computeIfAbsent(replacement.value(), ignored -> new ArrayDeque<>()).add(replacement);
            return true;
        });
        if (moved.isEmpty()) return;
        var prior = snapshot == null ? before : snapshot.slots();
        after.forEach((key, value) -> {
            if (prior.containsKey(key) && prior.get(key) == value) return;
            var slots = moved.get(value);
            if (slots == null || slots.isEmpty()) return;
            var replacement = slots.removeFirst();
            if (parent instanceof Map<?, ?> map)
                changedEntry((Map<Object, Object>) map, key, replacement.box(), value);
            else entries.put(key, replacement);
        });
    }

    Object slot(Object parent, Object key, Object value, Object original) {
        var entries = replacedBoxes == null ? null : replacedBoxes.get(parent);
        var replacement = entries == null ? null : entries.get(key);
        return replacement != null && replacement.value() == value ? replacement.box() : original;
    }

    void changedEntry(Map<Object, Object> map, Object key, Object previous, Object converted) {
        if (map != (Object) this) {
            // Driver children also need restoration when the codec renames a key.
            if (replacedBoxes == null) replacedBoxes = new IdentityHashMap<>();
            replacedBoxes.computeIfAbsent(map, ignored -> new LinkedHashMap<>())
                    .put(key, new Replacement(previous, converted));
        } else {
            rememberReplacedBox(map, key, previous, converted);
        }
        restoreLater(() -> {
            // Keep deliberate codec replacements. Only undo a slot still holding our wrapper.
            if (map.get(key) == converted && map.containsKey(key)) map.put(key, previous);
        });
    }

    void changedCollection(Collection<Object> collection, List<Object> previous, Collection<?> converted) {
        Map<Object, ArrayDeque<Integer>> positions = new IdentityHashMap<>();
        int index = 0;
        for (Object value : converted) {
            Object original = previous.get(index);
            if (value != original) rememberReplacedBox(collection, index, original, value);
            if (slot(collection, index, value, null) == null)
                positions.computeIfAbsent(value, ignored -> new ArrayDeque<>()).add(index);
            index++;
        }
        restoreLater(() -> {
            // Restore our remaining values even when a codec changed or reordered other slots.
            Collection<?> restored = PdkContainerValues.collection(collection, (key, position, value) -> {
                var box = slot(collection, position, value, null);
                if (box != null) return box;
                var slots = positions.get(value);
                return slots == null || slots.isEmpty() ? value : previous.get(slots.removeFirst());
            });
            if (restored != collection) {
                collection.clear();
                collection.addAll(restored);
            }
        });
    }

    private void restoreLater(Runnable restoration) {
        if (restorations == null) restorations = new ArrayList<>();
        restorations.add(restoration);
    }

    @Override
    public void close() {
        RuntimeException failure = null;
        // A later codec can move a temporary entry and fail before the final row is visited.
        if (driverEntries != null) {
            try {
                driverEntries.forEach((parent, before) ->
                        followMoves(parent, before, copies == null ? null : copies.get(parent)));
            } catch (RuntimeException restoreFailed) {
                failure = restoreFailed;
            }
            driverEntries = null;
        }
        if (restorations != null) {
            for (int index = restorations.size() - 1; index >= 0; index--) {
                try {
                    restorations.get(index).run();
                } catch (RuntimeException restoreFailed) {
                    if (failure == null) failure = restoreFailed;
                    else if (failure != restoreFailed) failure.addSuppressed(restoreFailed);
                }
            }
        }
        originals = null;
        payloads = null;
        copies = null;
        fallbacks = null;
        registeredContainers = null;
        replacedBoxes = null;
        latestResults = null;
        resultSources = null;
        refreshedBoxes = null;
        refresh = null;
        revision = 0;
        reads = null;
        field = null;
        view = null;
        restorations = null;
        if (failure != null) throw failure;
    }

}
