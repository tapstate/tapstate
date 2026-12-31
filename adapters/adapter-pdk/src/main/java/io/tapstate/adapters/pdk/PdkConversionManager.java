package io.tapstate.adapters.pdk;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.codec.filter.EntryFilter;
import io.tapdata.entity.codec.filter.StopFilterException;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapType;
import io.tapdata.entity.schema.value.TapArrayValue;
import io.tapdata.entity.schema.value.TapDoubleValue;
import io.tapdata.entity.schema.value.TapFloatValue;
import io.tapdata.entity.schema.value.TapMapValue;
import io.tapdata.entity.schema.value.TapNumberValue;
import io.tapdata.entity.schema.value.TapRawValue;
import io.tapdata.entity.schema.value.TapValue;
import java.util.Collection;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Keeps codec selection in the PDK while adapting its container traversal to portable rows. */
final class PdkConversionManager extends TapCodecsFilterManager {
    PdkConversionManager(TapCodecsRegistry codecs) {
        super(codecs);
        mapIteratorToTapValue = (map, filter) -> {
            PdkSourceRow originals = map instanceof PdkSourceRow row ? row : null;
            try {
                replace(map, (key, index, value) -> to(value,
                        PdkContainerValues.childPath("", key, index), false, filter, originals));
                if (originals != null) originals.onRefresh((payload, path) -> payload instanceof TapValue<?, ?>
                        ? to(payload, path, true, filter, originals)
                        : children(payload, path, filter, false, originals, false));
            } catch (StopFilterException stopped) {
                // Honor the PDK iterator's early-stop contract.
            }
        };
        mapIteratorFromTapValue = (map, filter) -> replace(map, (key, index, value) -> from(value,
                PdkContainerValues.childPath("", key, index), false, filter));
    }

    private Object to(Object value, String path, boolean nested, EntryFilter filter, PdkSourceRow originals) {
        // Apply the same traversal to a preconverted box's effective source value.
        if (value instanceof TapValue<?, ?> box && hasFallback(box)) {
            if (originals != null) originals.fallback(box);
            return to(box.getOriginValue(), path, nested, filter, originals);
        }
        if (originals != null) value = originals.registeredResult(value);
        // A parent codec can mutate a retained child. Visit its current contents without
        // invoking the child's codec again or replacing its original source provenance.
        if (originals != null && originals.wasConverted(value)) {
            Object current = value instanceof TapValue<?, ?> ? value : originals.revisit(value);
            var result = children(current, path, filter, false, originals, originals.replacedPayload(current));
            if (result != current) {
                if (current instanceof TapValue<?, ?>) originals.converted(result, originals.original(current, current));
                else originals.container(current, result);
            }
            return result;
        }
        if (value instanceof Number) checkPrecision(value);
        if (value instanceof java.math.BigInteger n && n.bitLength() >= Long.SIZE
                && codecsRegistry.getCustomToTapValueCodec(n.getClass()) == null) return n;
        // Select the array codec before a child conversion can widen the array to Object[].
        boolean array = value instanceof Object[];
        boolean custom = retainContainerClass(value);
        Object traversed = array ? value : children(value, path, filter, custom, originals, true);
        boolean registered = custom || traversed != value && retainContainerClass(traversed);
        if (registered) checkPrecision(traversed);
        if (originals != null && !registered
                && (value instanceof Collection<?> || value instanceof Map<?, ?>)) {
            originals.container(value, traversed);
        }
        var slots = registered && originals != null ? originals.beforeCodec(traversed) : null;
        Object converted = filter.filter(path, traversed, nested);
        if (slots != null) originals.followMoves(traversed, slots);
        // A declining codec can still have changed its input. Revisit its children,
        // remembering the fallback so an enclosing codec cannot reclassify a host copy.
        if ((array || registered) && (converted == null || converted == traversed
                || converted instanceof TapValue<?, ?> tap && PdkValueConversions.payloadValue(tap) == null)) {
            var fallback = children(traversed, path, filter, false, originals, true);
            if (originals != null) {
                if (array || value instanceof Collection<?> || value instanceof Map<?, ?>)
                    originals.container(value, fallback);
                originals.converted(fallback, value);
            }
            return fallback;
        }
        // A driver codec can introduce children even when it returns the original container.
        if (converted != traversed && converted instanceof TapValue<?, ?> box
                && PdkValueConversions.containerFactory(box) != null
                && (array || registered || traversed instanceof Number
                        || traversed instanceof java.time.temporal.Temporal || box.getValue() != traversed)) {
            converted = children(box, path, filter, false, originals, false);
        }
        if (originals != null && converted instanceof TapValue<?, ?> tap) {
            var result = remember(tap, value, originals);
            if (registered) originals.registeredContainer(traversed, result, slots);
            return result;
        }
        return converted == null ? traversed : converted;
    }

    private static TapValue<?, ?> remember(TapValue<?, ?> tap, Object value, PdkSourceRow originals) {
        // A codec can return the same numeric view for different inputs. Keep
        // provenance per occurrence without changing the connector's shared box.
        var kind = PdkValueConversions.valueKind(tap);
        if ("TapDoubleValue".equals(kind) || "TapFloatValue".equals(kind)) {
            var occurrence = "TapDoubleValue".equals(kind)
                    ? copyContainer(tap, new TapDoubleValue(), tap.getValue())
                    : copyContainer(tap, new TapFloatValue(), tap.getValue());
            originals.converted(occurrence, originals.original(tap, value));
            if (tap != value) originals.returnedBox(tap, occurrence);
            return occurrence;
        }
        if ("TapNumberValue".equals(kind)
                && PdkValueConversions.payloadValue(tap) instanceof Number number) {
            TapValue<?, TapNumber> occurrence;
            if (tap.getClass() == TapNumberValue.class) {
                var standard = new TapNumberValue();
                standard.setNumberValue(number);
                occurrence = standard;
            } else {
                occurrence = new NumericOccurrence(number);
            }
            occurrence.setOriginType(tap.getOriginType());
            occurrence.setTapType((TapNumber) tap.getTapType());
            occurrence.setOriginValue(tap.getOriginValue());
            // A container codec may forward a child already converted in this image.
            originals.converted(occurrence, value instanceof Number ? value : originals.original(tap, value));
            if (tap != value) originals.returnedBox(tap, occurrence);
            return occurrence;
        }
        originals.converted(tap, value);
        return tap;
    }

    // Connector number boxes can carry narrow types that TapNumberValue cannot represent.
    private static final class NumericOccurrence extends TapValue<Number, TapNumber> {
        NumericOccurrence(Number number) { value = number; }
        @Override public TapType createDefaultTapType() { return new TapNumber(); }
        @Override public Class<? extends TapType> tapTypeClass() { return TapNumber.class; }
    }

    private static boolean hasFallback(TapValue<?, ?> box) {
        return PdkValueConversions.payloadValue(box) == null
                && box.getOriginValue() != null && box.getOriginValue() != box;
    }

    private static void checkPrecision(Object value) {
        if (value instanceof java.math.BigDecimal decimal) io.tapstate.core.event.RowDecimals.requireExact(decimal);
        else if (value instanceof java.math.BigInteger n && n.bitLength() >= Long.SIZE)
            io.tapstate.spi.sink.internal.SourceNumbers.exactDecimal(n);
        else if (value instanceof TapValue<?, ?> tap)
            checkPrecision(hasFallback(tap) ? tap.getOriginValue() : PdkValueConversions.payloadValue(tap));
        else if (value instanceof Object[] array) {
            for (Object item : array) checkPrecision(item);
        } else if (value instanceof Map<?, ?> map) checkPrecision(map.values());
        else if (value instanceof Collection<?> items) items.forEach(PdkConversionManager::checkPrecision);
    }

    private Object children(Object value, String path, EntryFilter filter, boolean customContainer,
            PdkSourceRow originals, boolean sourceBox) {
        PdkContainerValues.Child child = (key, index, item) -> {
            var converted = to(item, PdkContainerValues.childPath(path, key, index), true, filter, originals);
            if (!sourceBox && originals != null && item instanceof TapValue<?, ?> box
                    && converted != item && converted instanceof TapValue<?, ?> copy
                    && originals.original(copy, null) == item && PdkValueConversions.payloadValue(copy) instanceof Number)
                originals.returnedBox(box, copy);
            return converted;
        };
        if (value instanceof Object[] array) {
            return PdkContainerValues.array(originals == null ? array : (Object[]) originals.revisit(array), child);
        }
        if (value instanceof TapValue<?, ?> raw) {
            var factory = PdkValueConversions.containerFactory(raw);
            if (factory == null) {
                // A returned wrapper can enclose the same mutable numeric view on every call.
                if (originals == null || originals.wasConverted(raw)) return raw;
                return switch (PdkValueConversions.valueKind(raw)) {
                    case "TapNumberValue", "TapFloatValue", "TapDoubleValue" -> {
                        var occurrence = remember(raw, raw, originals);
                        if (sourceBox) originals.rememberPayload(raw);
                        else if (occurrence != raw) originals.returnedBox(raw, occurrence);
                        yield occurrence;
                    }
                    case null, default -> raw;
                };
            }
            Object initial = raw.getValue();
            Object prior = !sourceBox && originals != null ? originals.current(initial) : initial;
            Object payload = originals == null ? initial : originals.revisit(initial);
            // A changed source needs the refreshed children on every alias.
            boolean repeated = payload != initial && payload == prior;
            PdkContainerValues.Child member = repeated
                    ? (key, index, item) -> child.apply(key, index, originals.returnedMember(item)) : child;
            var converted = switch (payload) {
                case TapValue<?, ?> inner -> sourceBox || hasFallback(inner) ? to(inner, path, true, filter, originals)
                        : children(inner, path, filter, false, originals, false);
                case Object[] array -> PdkContainerValues.array(array, member);
                case Map<?, ?> map -> PdkContainerValues.map(map, member);
                case Collection<?> items -> PdkContainerValues.collection(items, member);
                // A source box can wrap a registered driver scalar. A codec's own
                // scalar output is final, even if it uses that same driver class.
                case Object item when sourceBox && codecsRegistry.getCustomToTapValueCodec(item.getClass()) != null ->
                        to(item, path, true, filter, originals);
                case null, default -> payload;
            };
            // A parent may reuse the converted payload without its PDK wrapper.
            boolean container = converted instanceof Object[] || converted instanceof Map<?, ?>
                    || converted instanceof Collection<?>;
            // A later return must not redirect an earlier occurrence to the new copy.
            if (originals != null && container && !(payload instanceof TapValue<?, ?>))
                originals.container(repeated ? converted : payload, converted);
            // A codec may repoint its returned box on the next call. Preserve the
            // current payload reference while continuing to track edits within it.
            if (converted == raw.getValue() && (sourceBox || originals == null || originals.wasConverted(raw)))
                return raw;
            // A sibling can still replace the source payload after its children were copied.
            if (sourceBox && originals != null) originals.rememberPayload(raw);
            var copy = copyContainer(raw, factory.get(), converted);
            if (!sourceBox && originals != null && !originals.wasConverted(raw))
                originals.returnedBox(raw, copy);
            if (originals != null && payload instanceof TapValue<?, ?>)
                originals.rememberReplacedBox(copy, null, payload, converted);
            return copy;
        }
        if (value instanceof Map<?, ?> map) {
            var input = originals == null ? map : (Map<?, ?>) originals.revisit(map);
            if (customContainer) {
                // PDK codecs receive their registered driver class, with its original mutation
                // semantics. Replacing a driver map with a plain map would select another codec.
                replace(map, input == map ? child : (key, index, item) ->
                        child.apply(key, index, input.containsKey(key) ? input.get(key) : item), originals);
                return map;
            }
            Map<?, ?> converted = PdkContainerValues.map(input, child);
            // A host copy must not opt the input into a codec for an unrelated concrete class.
            if (converted != map && codecsRegistry.getCustomToTapValueCodec(converted.getClass()) != null) {
                return new TraversedMap(converted);
            }
            return converted;
        }
        if (value instanceof Collection<?> collection) {
            // Reuse children visited through a box, while selecting the container codec on its source class.
            var input = originals == null ? collection : (Collection<?>) originals.revisit(collection);
            Collection<?> converted = PdkContainerValues.collection(input, child);
            if (customContainer) {
                replaceCollection(collection, converted, originals);
                return collection;
            }
            // The stock PDK normalizes collections to ArrayList before choosing its codec.
            // Reuse is safe only when it cannot bypass a codec registered for that normalized class.
            if (converted.getClass() != ArrayList.class
                    && codecsRegistry.getCustomToTapValueCodec(ArrayList.class) != null) {
                return new ArrayList<>(converted);
            }
            return converted;
        }
        return value;
    }

    // The PDK skips preconverted containers. Visit their children without mutating the source box.
    @SuppressWarnings("unchecked")
    private static <V, T extends TapType> TapValue<V, T> copyContainer(
            TapValue<?, ?> source, TapValue<V, T> copy, Object converted) {
        copy.setValue((V) converted);
        copy.setOriginType(source.getOriginType());
        copy.setOriginValue(source.getOriginValue());
        copy.setTapType((T) source.getTapType());
        return copy;
    }

    private boolean retainContainerClass(Object value) {
        if (!(value instanceof Object[] || value instanceof Map<?, ?> || value instanceof Collection<?>)) return false;
        return codecsRegistry.getCustomToTapValueCodec(value.getClass()) != null;
    }

    @SuppressWarnings("unchecked")
    private static void replaceCollection(Collection<?> original, Collection<?> converted, PdkSourceRow originals) {
        if (original == converted) return;
        Collection<Object> mutable = (Collection<Object>) original;
        List<Object> previous = new ArrayList<>(mutable);
        try {
            mutable.clear();
            mutable.addAll(converted);
        } catch (RuntimeException | Error failure) {
            // A checked or constrained collection can reject a replacement after clear succeeds.
            try {
                mutable.clear();
                mutable.addAll(previous);
            } catch (RuntimeException | Error rollbackFailure) {
                if (failure != rollbackFailure) failure.addSuppressed(rollbackFailure);
            }
            throw failure;
        }
        if (originals != null) originals.changedCollection(mutable, previous, converted);
    }

    /** Private traversal copies cannot match connector registrations for ordinary map classes. */
    private static final class TraversedMap extends LinkedHashMap<Object, Object> {
        private static final long serialVersionUID = 1L;

        private TraversedMap(Map<?, ?> values) {
            super(values);
        }
    }

    private static Object from(Object value, String path, boolean nested, EntryFilter filter) {
        Object converted = filter.filter(path, value, nested);
        Object result = converted == null ? value : converted;
        boolean rawContainer = value instanceof TapRawValue raw
                && (raw.getValue() instanceof Map<?, ?> || raw.getValue() instanceof Collection<?>
                        || raw.getValue() instanceof Object[]);
        if ((value instanceof TapMapValue || rawContainer) && result instanceof Map<?, ?> map) {
            return PdkContainerValues.map(map, (key, index, child) ->
                    from(child, PdkContainerValues.childPath(path, key, index), true, filter));
        }
        if ((value instanceof TapArrayValue || rawContainer) && result instanceof Collection<?> collection) {
            return PdkContainerValues.collection(collection, (key, index, child) ->
                    from(child, path + ".#" + index, true, filter));
        }
        if ((value instanceof Object[] || rawContainer) && result instanceof Object[] array) {
            return PdkContainerValues.array(array, (key, index, child) ->
                    from(child, path + ".#" + index, true, filter));
        }
        return result;
    }

    private static void replace(Map<?, ?> values, PdkContainerValues.Child child) {
        replace(values, child, null);
    }

    @SuppressWarnings("unchecked")
    private static void replace(Map<?, ?> values, PdkContainerValues.Child child, PdkSourceRow originals) {
        Map<Object, Object> mutable = (Map<Object, Object>) values;
        int index = 0;
        for (Map.Entry<Object, Object> entry : mutable.entrySet()) {
            Object next = child.apply(entry.getKey(), index++, entry.getValue());
            if (next != entry.getValue()) {
                Object previous = entry.setValue(next);
                if (originals != null) originals.changedEntry(mutable, entry.getKey(), previous, next);
            }
        }
    }
}
