package io.tapstate.spi.store;

import java.time.Instant;
import java.util.Map;

/** Store-owned inspection. Only live replacement may follow writer progress. Membership stays frozen. */
public interface SrsFreshFullPreparation {
    SrsChainState originalChain();
    /** After a failed publish, true only if this preparation could not have committed a successor. */
    default boolean publicationExcluded() { return false; }

    SrsFreshFullReceipt publish(long snapshotEpoch, String sourcePosition,
                               Map<String, SourceTable> actualTables, Instant preparedAt);
}
