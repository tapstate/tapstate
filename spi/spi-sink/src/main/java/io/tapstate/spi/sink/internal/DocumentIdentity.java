package io.tapstate.spi.sink.internal;

import io.tapstate.core.event.ConvertedValue;
import java.util.Collection;
import java.util.Map;
import java.util.Objects;

/** Shared only by sink admission and the native writer's immutable document key check. */
public final class DocumentIdentity {
    private DocumentIdentity() { }

    /** A BSON document's field order is part of its identity, including documents nested inside it. */
    public static boolean same(Object before, Object after) {
        if (before == after) return true;
        if (before instanceof ConvertedValue left && "Int32".equals(left.valueKind())) {
            before = left.value();
        }
        if (after instanceof ConvertedValue right && "Int32".equals(right.valueKind())) {
            after = right.value();
        }
        if (before instanceof Map<?, ?> left && after instanceof Map<?, ?> right) {
            if (left.size() != right.size()) return false;
            var next = right.entrySet().iterator();
            for (var field : left.entrySet()) {
                var other = next.next();
                if (!Objects.equals(field.getKey(), other.getKey())
                        || !same(field.getValue(), other.getValue())) return false;
            }
            return true;
        }
        if (before instanceof Collection<?> left && after instanceof Collection<?> right) {
            if (left.size() != right.size()) return false;
            var next = right.iterator();
            for (Object item : left) {
                if (!same(item, next.next())) return false;
            }
            return true;
        }
        if (before instanceof ConvertedValue left && after instanceof ConvertedValue right) {
            return Objects.equals(left.originType(), right.originType())
                    && Objects.equals(left.valueKind(), right.valueKind())
                    && Objects.equals(left.typeDescription(), right.typeDescription())
                    && Objects.equals(left.temporalDescription(), right.temporalDescription())
                    && same(left.value(), right.value());
        }
        return Objects.deepEquals(before, after);
    }
}
