package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoJoinResultStore;
import io.tapstate.adapters.mongostore.MongoJoinResultStore.Change;
import io.tapstate.adapters.mongostore.MongoJoinResultStore.Effect;
import io.tapstate.adapters.pdk.PdkJoinWriter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.runtime.engine.join.JoinStateEncoding;
import io.tapstate.spi.store.IoError;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import io.tapstate.runtime.engine.join.JoinStores;

/** Serial full-load settlement for one physical target. Capture ACK belongs to the outer pipeline. */
final class JoinReplicaFullLoad implements AutoCloseable {
    private final String pipeline;
    private final JoinReplicaMatches matches;
    private final MongoJoinResultStore store;
    private final List<String> keys;
    private final PdkJoinWriter writer;
    private final Executor cleanup;
    private final JoinStores privateState;

    JoinReplicaFullLoad(String pipeline, JoinReplicaMatches matches, MongoJoinResultStore store, List<String> keys,
            PdkJoinWriter writer, Executor cleanup, JoinStores privateState) {
        this.privateState = privateState;
        this.pipeline = pipeline;
        this.matches = matches;
        this.store = store;
        this.keys = List.copyOf(keys);
        this.writer = writer;
        this.cleanup = cleanup;
    }

    /** On recovery, finish the original open fact before the next scan. A null image requires
     * independent proof of deletion at the retained position, including any source-key reuse. */
    boolean resume(String instance, Map<String, Object> image) {
        store.pending().ifPresent(this::apply);
        store.restartFact(instance);
        return replace(instance, image);
    }

    /** Finish the interrupted head before the new traversal can consume its first input. */
    long beginScan() {
        var saved = store.checkpoint();
        if (saved.fact() != null) {
            var input = store.recoveryInput(saved.fact());
            var image = input.length == 0 ? null : JoinStateEncoding.decodeRow(input);
            if (!resume(saved.fact(), image)) throw refused();
        }
        if (saved.complete()) {
            scheduleCleanup();
            return saved.scan();
        }
        return store.startScan().scan();
    }

    boolean fact(String instance, Map<String, Object> image) {
        return fact(instance, image, null);
    }

    boolean fact(String instance, Map<String, Object> image, MongoJoinResultStore.Event origin) {
        store.beginFact(instance, image == null ? new byte[0] : JoinStateEncoding.encodeRow(image), origin);
        return replace(instance, image);
    }

    // Only one consecutive run is retained. Repeated values separated by other results
    // are still combined by the store. A keyed duplicate must reach the collision check.
    private final class Contributions {
        private Change run;

        void add(Change next) {
            if (next.keyed()) {
                store.stage(next);
            } else if (run != null && java.util.Arrays.equals(run.row(), next.row())) {
                run = new Change(run.fact(), run.identity(), run.row(), Math.incrementExact(run.count()), false);
            } else {
                flush();
                run = next;
            }
        }

        void flush() {
            if (run != null) store.stage(run);
            run = null;
        }
    }

    private boolean replace(String instance, Map<String, Object> image) {
        var contributions = new Contributions();
        if (image != null && !matches.enumerate(image, result -> {
            var row = canonical(result.projection());
            var selected = new LinkedHashMap<String, Object>();
            for (var key : keys) {
                if (row.get(key) == null) throw refused();
                selected.put(key, row.get(key));
            }
            byte[] payload = JoinStateEncoding.encodeRow(row);
            String identity = digest(keys.isEmpty() ? payload : JoinStateEncoding.encodeRow(selected));
            contributions.add(new Change(instance, identity, payload, 1, !keys.isEmpty()));
        })) {
            store.restartFact(instance);
            return false;
        }
        contributions.flush();
        for (var next = store.staged(); next.isPresent(); next = store.staged()) apply(store.dispatch(next.get()));
        for (var old = store.stale(); old.isPresent(); old = store.stale()) apply(store.dispatch(old.get()));
        matches.persist(privateState, instance, image);
        store.confirmPrivate(instance, image != null);
        return true;
    }

    private void apply(Effect effect) {
        if (effect.keyed() != !keys.isEmpty()) throw refused();
        store.clearPeers(effect.operation());
        writer.reconcile(JoinStateEncoding.decodeRow(effect.row()), effect.desired(), peers(effect.operation()), () -> {
            if (store.pending().filter(expected -> effect.operation().equals(expected.operation())).isEmpty())
                throw refused();
        });
        store.committed(effect.operation());
        store.settle(effect.operation());
    }

    /** Only a proven complete scan may use absence to retract an old instance. */
    void covered(long scan) {
        if (scan < 1 || store.checkpoint().scan() != scan) throw refused();
        for (var unseen = store.unseen(); unseen.isPresent(); unseen = store.unseen()) {
            String instance = unseen.get();
            fact(instance, null);
        }
        store.finishScan(scan);
        scheduleCleanup();
    }

    void scheduleCleanup() {
        cleanup.execute(() -> { while (store.reclaimPage()) { /* Drain bounded pages. */ } });
    }

    private PdkJoinWriter.Peers peers(String operation) {
        return new PdkJoinWriter.Peers() {
            @Override public void record(Map<String, Object> peer, boolean verify) {
                byte[] bytes = JoinStateEncoding.encodeRow(canonical(matches.peerImage(peer)));
                store.peer(operation, digest(bytes), bytes, verify);
            }

            @Override public void validate() { store.validatePeers(operation); }

            @Override public PdkJoinWriter.Peer next(String after) {
                return store.nextPeer(operation, after).map(peer -> new PdkJoinWriter.Peer(peer.identity(),
                        JoinStateEncoding.decodeRow(peer.before()), peer.count())).orElse(null);
            }
        };
    }

    // Decimal equality ignores scale both in SQL and in the target readback comparison.
    static Map<String, Object> canonical(Map<String, Object> row) {
        var result = new LinkedHashMap<String, Object>();
        row.forEach((field, value) -> result.put(field, value instanceof java.math.BigDecimal decimal
                ? decimal.stripTrailingZeros() : value));
        return result;
    }

    private static String digest(byte[] value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    @Override public void close() { writer.close(); }

    private TapstateException refused() {
        return new TapstateException(IoError.JOIN_TARGET_UNPROVEN, Map.of("pipeline", pipeline), null);
    }
}
