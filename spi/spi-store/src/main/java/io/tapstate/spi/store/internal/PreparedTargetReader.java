package io.tapstate.spi.store.internal;

import io.tapstate.spi.store.SinkPreparationStore;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Read the original body under the writer's existing receipt and execution proof. */
public interface PreparedTargetReader {
    record Batch(List<SinkPreparationStore.Snapshot> receipts, Set<SinkPreparationStore.Input> modeled) {
        public Batch {
            receipts = List.copyOf(receipts);
            modeled = Set.copyOf(modeled);
        }
    }

    Batch readReceipts(List<SinkPreparationStore.Input> originals);
    Optional<byte[]> readPreparedTarget(SinkPreparationStore.Input original);
}
