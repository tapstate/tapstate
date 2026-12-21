package io.tapstate.spi.store;

import java.util.Objects;

/** The fixed business scope's SRS facets, assembled together on one storage owner. */
public record SrsStores(SrsChainStore chains, SrsModelStore models, SrsLogStore log, SrsConsumerStore consumers,
                        SrsBatchCheckpointStore batchCheckpoints) {
    public SrsStores(SrsChainStore chains, SrsModelStore models, SrsLogStore log, SrsConsumerStore consumers) {
        this(chains, models, log, consumers, SrsBatchCheckpointStore.NONE);
    }

    public SrsStores {
        Objects.requireNonNull(chains, "chains"); Objects.requireNonNull(models, "models");
        Objects.requireNonNull(log, "log"); Objects.requireNonNull(consumers, "consumers");
        Objects.requireNonNull(batchCheckpoints, "batchCheckpoints");
    }
}
