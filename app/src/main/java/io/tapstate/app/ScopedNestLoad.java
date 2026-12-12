package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.adapters.mongostore.MongoNestFullLoadStore;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.runtime.engine.nest.NestBinding;
import io.tapstate.runtime.srs.RowKeyV1;
import io.tapstate.spi.store.SrsConsumerRun;
import java.io.Serializable;
import java.util.Base64;
import java.util.List;
import java.util.Map;

/** A single direct upsert view whose unique key is also the source and assembly identity. */
record ScopedNestLoad(SrsConsumerRun run, String step, String owner, String root, String target, String field)
        implements Serializable {
    static final String STORES = "tapstate.nest-load-stores";

    @FunctionalInterface
    interface Open {
        MongoNestFullLoadStore open(SrsConsumerRun run, String step, String root, Runnable current);
    }

    Bound bind(HazelcastInstance member) {
        var current = ScopedSrsConsumerAccess.bind(member, run).requireActive();
        if (!(member.getUserContext().get(STORES) instanceof Open stores)) throw ScopedSrsConsumerAccess.refused(run);
        return new Bound(stores.open(run, step, root, current), current);
    }

    final class Bound implements NestBinding.SnapshotWrites {
        private final MongoNestFullLoadStore store;
        private final Runnable current;
        private final java.util.Set<String> inherited;

        Bound(MongoNestFullLoadStore store, Runnable current) {
            this.store = store;
            this.current = current;
            inherited = store.recoveryKeys(target, field);
        }

        private String key(Envelope row) {
            var value = (row.after() == null ? row.before() : row.after()).get(field);
            if (value == null) throw ScopedSrsConsumerAccess.refused(run);
            return Base64.getEncoder().encodeToString(RowKeyV1.encode(Map.of(field, value)));
        }

        @Override public Runnable protect(List<Envelope> documents) {
            var keys = documents.stream().map(this::key).toList();
            for (;;) {
                current.run();
                long registered = store.register(target, field, keys);
                if (registered > 0) return () -> store.stateConfirmed(registered);
                try {
                    Thread.sleep(50);
                } catch (InterruptedException stop) {
                    Thread.currentThread().interrupt();
                    throw ScopedSrsConsumerAccess.refused(run);
                }
            }
        }

        Runnable dispatch(List<Envelope> documents) {
            var keys = documents.stream().filter(row -> {
                var position = row.positions().get(root);
                return position != null && position.order().seq() == SourceOrder.SNAPSHOT_SEQ
                        && row.positions().values().stream().allMatch(p -> p.order().seq() == SourceOrder.SNAPSHOT_SEQ);
            }).map(this::key).toList();
            var changes = new java.util.LinkedHashMap<String, Long>();
            if (!inherited.isEmpty()) {
                for (var row : documents) {
                    var at = row.positions().get(root);
                    if (at == null || at.order().seq() < 0) continue;
                    var key = key(row);
                    if (inherited.contains(key)) changes.merge(key, at.order().seq(), Math::max);
                }
            }
            if (keys.isEmpty() && changes.isEmpty()) return null;
            if (!keys.isEmpty()) store.dispatch(target, field, keys);
            return () -> {
                if (!keys.isEmpty()) store.targetConfirmed(target, field, keys);
                if (!changes.isEmpty()) store.changesConfirmed(target, field, changes);
            };
        }
    }
}
