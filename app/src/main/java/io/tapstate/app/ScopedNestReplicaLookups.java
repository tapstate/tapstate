package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.PayloadBytes;
import io.tapstate.runtime.engine.nest.NestBinding;
import io.tapstate.runtime.engine.nest.NestLookup;
import io.tapstate.runtime.srs.SrsReplicaLookup;
import io.tapstate.runtime.srs.SrsReplicaRows;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsConsumerRun;
import io.tapstate.spi.store.SrsReplicaControl;
import io.tapstate.spi.store.SrsReplicaControlStore;
import io.tapstate.spi.store.SrsReplicaId;
import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Reads each selected lookup row from the table and replica key bound to the original consumer. */
record ScopedNestReplicaLookups(Map<String, Input> inputs) implements NestBinding.ReplicaLookups {
    static final String STORES = "tapstate.nest-replica-lookup-stores";
    private static final int KEYS_PER_QUERY = 16;
    private static final long WAIT_MILLIS = 100;
    private static final long SELECTED_BYTES_PER_QUERY = 8L * 1024 * 1024;

    @FunctionalInterface
    interface OpenStores {
        Stores open(CacheBusinessScope scope, Runnable active);
    }

    record Stores(SrsReplicaControlStore controls, io.tapstate.spi.store.SrsReplicaLookup rows) {}

    record Input(SrsConsumerRun run, String source, String binding, String database, String schema, String table,
            long floor, long keyVersion, List<String> rowKey, String preservedIdField) implements Serializable {
        Input {
            rowKey = List.copyOf(rowKey);
        }

        SrsReplicaId id() {
            return new SrsReplicaId(run.cacheScope(), source, binding, database, schema, table);
        }
    }

    ScopedNestReplicaLookups {
        inputs = Map.copyOf(inputs);
    }

    @Override
    public NestBinding.ReplicaLookup bind(HazelcastInstance member, NestLookup lookup) {
        var input = inputs.get(lookup.mapName());
        if (input == null) return null;
        var active = ScopedSrsConsumerAccess.bind(member, input.run()).requireActive();
        if (!(member.getUserContext().get(STORES) instanceof OpenStores views)) {
            throw ScopedSrsConsumerAccess.refused(input.run());
        }
        return new Read(input, lookup, views.open(input.run().cacheScope(), active), active);
    }

    private static final class Read implements NestBinding.ReplicaLookup {
        private final Input input;
        private final NestLookup relation;
        private final Stores stores;
        private final Runnable active;
        private final SrsReplicaId id;
        private long generation;
        private long applied = Long.MIN_VALUE;
        private SrsReplicaLookup lookup;

        Read(Input input, NestLookup relation, Stores stores, Runnable active) {
            this.input = input;
            this.relation = relation;
            this.stores = stores;
            this.active = active;
            this.id = input.id();
        }

        @Override
        public synchronized void await(Envelope event) {
            var position = event.position();
            if (position == null) throw unavailable(null);
            ready(Math.max(input.floor(), position.order().seq()));
        }

        @Override
        public synchronized Map<Object, Map<String, Object>> read(Map<Object, Map<String, Object>> selected) {
            Map<Object, Map<String, Object>> resolved = new LinkedHashMap<>();
            Map<Object, Map<String, Object>> batch = new LinkedHashMap<>();
            ready(input.floor());
            long batchBytes = 0;
            for (var entry : selected.entrySet()) {
                var key = entry.getKey();
                var row = entry.getValue();
                resolved.put(key, Map.of());
                if (row.isEmpty()) continue;
                long rowBytes = PayloadBytes.ofRow(row);
                if (!batch.isEmpty() && (batch.size() == KEYS_PER_QUERY
                        || rowBytes > SELECTED_BYTES_PER_QUERY - batchBytes)) {
                    readBatch(batch, resolved);
                    batch.clear();
                    batchBytes = 0;
                }
                batch.put(key, row);
                batchBytes += rowBytes;
            }
            if (!batch.isEmpty()) readBatch(batch, resolved);
            return resolved;
        }

        private void readBatch(Map<Object, Map<String, Object>> batch,
                Map<Object, Map<String, Object>> resolved) {
            for (;;) {
                active.run();
                try {
                    var found = lookup.selected(id, generation, input.keyVersion(), input.floor(), batch);
                    if (found.isPresent()) {
                        found.orElseThrow().forEach((key, row) -> {
                            if (relation.matchesRelation(key, row)) resolved.put(key, row);
                        });
                        return;
                    }
                } catch (SrsReplicaRows.Failure invalid) {
                    throw new TapstateException(IoError.SRS_REPLICA_IMAGE_UNPROVEN,
                            Map.of("source", id.sourceId(), "table", id.table()), invalid);
                }
                var control = stores.controls().load(id).orElseThrow(() -> unavailable(null));
                if (!sameGeneration(control) || control.canRead(generation, input.keyVersion(), input.floor())) {
                    throw unavailable(null);
                }
                pause();
            }
        }

        private boolean sameGeneration(SrsReplicaControl control) {
            return control.generation() == generation && control.keyVersion() == input.keyVersion();
        }

        private void ready(long required) {
            active.run();
            while (applied < required) {
                var control = stores.controls().load(id).orElse(null);
                if (control != null && (generation != 0 ? !sameGeneration(control)
                        : control.keyVersion() != input.keyVersion())) throw unavailable(null);
                if (control != null && control.canRead(control.generation(), input.keyVersion(), required)) {
                    generation = control.generation();
                    applied = control.acknowledgedThrough();
                    if (lookup == null) {
                        lookup = new SrsReplicaLookup(stores.rows(), new SrsReplicaRows(control.collection(),
                                input.rowKey(), "_id", input.preservedIdField()));
                    }
                    return;
                }
                pause();
            }
        }

        private void pause() {
            try {
                Thread.sleep(WAIT_MILLIS);
                active.run();
            } catch (InterruptedException stop) {
                Thread.currentThread().interrupt();
                throw unavailable(stop);
            }
        }

        private TapstateException unavailable(Throwable cause) {
            return new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE,
                    Map.of("chain", input.run().miningChainId()), cause);
        }
    }
}
