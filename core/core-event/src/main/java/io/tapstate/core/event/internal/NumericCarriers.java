package io.tapstate.core.event.internal;

import io.tapstate.core.common.JsonReader;
import io.tapstate.core.event.ConvertedValue;
import java.math.BigInteger;
import java.util.Map;

/** The portable numeric payloads accepted by row image and Join result readers. */
public final class NumericCarriers {
    private NumericCarriers() { }

    public static boolean marked(ConvertedValue value) {
        return validPayload(value, false);
    }

    /** A future kind can still carry a portable value. A known box must fit its declared width. */
    public static boolean malformed(ConvertedValue value) {
        return switch (value.valueKind()) {
            case "RawNumber", "ExactNumber" -> value.temporalDescription() != null
                    || !(value.value() instanceof Number || value.value() instanceof ConvertedValue number && marked(number))
                    || !validDescription(value.typeDescription());
            case null, default -> !validPayload(value, true);
        };
    }

    private static boolean validDescription(String description) {
        if (description == null) return true;
        try {
            return JsonReader.parseUnique(description) instanceof Map<?, ?>;
        } catch (IllegalArgumentException malformed) {
            // Parser messages can include source data.
            return false;
        }
    }

    private static boolean validPayload(ConvertedValue value, boolean unknown) {
        boolean valid;
        switch (value.valueKind()) {
            case "Int8" -> valid = value.value() instanceof Long n && n == n.byteValue();
            case "Int16" -> valid = value.value() instanceof Long n && n == n.shortValue();
            case "Int32" -> valid = value.value() instanceof Long n && n == n.intValue();
            case "BigInteger" -> valid = value.value() instanceof Long;
            case "WideInteger" -> valid = value.value() instanceof BigInteger n && n.bitLength() >= Long.SIZE;
            case "Float32" -> valid = value.value() instanceof Double n && Double.compare(n, n.floatValue()) == 0;
            case null, default -> { return unknown; }
        }
        return valid && value.temporalDescription() == null;
    }
}
