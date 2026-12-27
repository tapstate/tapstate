package io.tapstate.core.event.internal;

import io.tapstate.core.event.ConvertedValue;
import java.math.BigInteger;

/** The portable numeric payloads accepted by row image and Join result readers. */
public final class NumericCarriers {
    private NumericCarriers() { }

    public static boolean marked(ConvertedValue value) {
        return validPayload(value, false);
    }

    /** A future kind can still carry a portable value. A known box must fit its declared width. */
    public static boolean malformed(ConvertedValue value) {
        return switch (value.valueKind()) {
            case "RawNumber", "ExactNumber" -> value.temporalDescription() != null || !(value.value() instanceof Number
                    || value.value() instanceof ConvertedValue number && marked(number));
            case null, default -> !validPayload(value, true);
        };
    }

    private static boolean validPayload(ConvertedValue value, boolean unknown) {
        return switch (value.valueKind()) {
            case "Int8" -> value.value() instanceof Long n && n == n.byteValue();
            case "Int16" -> value.value() instanceof Long n && n == n.shortValue();
            case "Int32" -> value.value() instanceof Long n && n == n.intValue();
            case "BigInteger" -> value.value() instanceof Long;
            case "WideInteger" -> value.value() instanceof BigInteger;
            case "Float32" -> value.value() instanceof Double n && Double.compare(n, n.floatValue()) == 0;
            case null, default -> unknown;
        };
    }
}
