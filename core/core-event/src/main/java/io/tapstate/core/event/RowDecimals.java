package io.tapstate.core.event;

import io.tapstate.core.common.TapstateException;
import java.math.BigDecimal;
import java.util.Map;

/** Checks the shared decimal range before a driver can round or disclose the original value. */
public final class RowDecimals {
    private RowDecimals() { }

    public static BigDecimal requireExact(BigDecimal value) {
        if (value.signum() == 0) return value;
        // A nonzero coefficient has at most 34 digits. Its least significant digit
        // can be at 10^-6176 and its most significant at 10^6144.
        long adjusted = (long) value.precision() - value.scale() - 1;
        if (adjusted >= -6176 && adjusted <= 6144) {
            if (value.precision() <= 34 && value.scale() <= 6176) return value;
            var significant = value.stripTrailingZeros();
            if (significant.precision() <= 34 && significant.scale() <= 6176) return value;
        }
        throw new TapstateException(RowValueError.DECIMAL_NOT_EXACT, Map.of("targetType", "Decimal128"), null);
    }
}
