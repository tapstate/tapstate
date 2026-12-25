package io.tapstate.spi.store;

import java.time.Instant;
import java.util.Map;

/** Store-owned inspection. Only live replacement may follow writer progress. Membership stays frozen. */
public interface SrsFreshFullPreparation {
    SrsChainState originalChain();
    SrsFreshFullReceipt publish(long snapshotEpoch, String sourcePosition,
                               Map<String, SourceTable> actualTables, Instant preparedAt);
}
