package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.SrsLogDetails;
import io.tapstate.spi.store.StorePort;

import java.util.Map;
import java.util.Optional;

/** On-demand statistics for a table belonging to the requested saved Source and capture. */
public final class SourceLogQueryService {
    private final StorePort store;

    public SourceLogQueryService(StorePort store) { this.store = java.util.Objects.requireNonNull(store); }

    public Optional<SrsLogDetails> detail(String source, String capture, String table, int days) {
        if (capture.isBlank() || table.isBlank() || table.length() > 512 || days != 7 && days != 14 && days != 30) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", "A capture, table and a UTC range of 7, 14 or 30 days are required"), null);
        }
        return store.srsLogDetails(source, capture, table, days);
    }
}
