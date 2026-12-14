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
import java.util.function.Consumer;

/** Serial full-load settlement for one physical target. Capture ACK belongs to the outer pipeline. */
final class JoinReplicaFullLoad implements AutoCloseable {
    private final String pipeline;
    private final JoinReplicaMatches matches;
    private final MongoJoinResultStore store;
    private final List<String> keys;
    private final PdkJoinWriter writer;
    private final Executor cleanup;

    JoinReplicaFullLoad(String pipeline, JoinReplicaMatches matches, MongoJoinResultStore store, List<String> keys,
            PdkJoinWriter writer, Executor cleanup) {
        this.pipeline = pipeline;
        this.matches = matches;
        this.store = store;
        this.keys = List.copyOf(keys);
        this.writer = writer;
        this.cleanup = cleanup;
    }

    /** On recovery, finish the original open fact before the next scan. A null image requires
     * independent proof of deletion at the retained position, including any source-key reuse. */
    boolean resume(String instance, Map<String, Object> image, Runnable persistPrivate) {
        store.pending().ifPresent(this::apply);
        store.restartFact(instance);
        return replace(instance, image, persistPrivate);
    }

    boolean fact(String instance, Map<String, Object> image, Runnable persistPrivate) {
        store.beginFact(instance);
        return replace(instance, image, persistPrivate);
    }

    private boolean replace(String instance, Map<String, Object> image, Runnable persistPrivate) {
        if (image != null && !matches.enumerate(image, result -> {
            var row = canonical(result.projection());
            var selected = new LinkedHashMap<String, Object>();
            for (var key : keys) {
                if (row.get(key) == null) throw refused();
                selected.put(key, row.get(key));
            }
            byte[] payload = JoinStateEncoding.encodeRow(row);
            String identity = digest(keys.isEmpty() ? payload : JoinStateEncoding.encodeRow(selected));
            store.stage(new Change(instance, identity, payload, 1, !keys.isEmpty()));
        })) {
            store.restartFact(instance);
            return false;
        }
        for (var next = store.staged(); next.isPresent(); next = store.staged()) apply(store.dispatch(next.get()));
        for (var old = store.stale(); old.isPresent(); old = store.stale()) apply(store.dispatch(old.get()));
        persistPrivate.run();
        store.confirmPrivate(instance);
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
    void covered(long scan, Consumer<String> removePrivate) {
        if (scan < 1 || store.checkpoint().scan() != scan) throw refused();
        for (var unseen = store.unseen(); unseen.isPresent(); unseen = store.unseen()) {
            String instance = unseen.get();
            fact(instance, null, () -> removePrivate.accept(instance));
        }
        store.finishScan(scan);
        cleanup.execute(() -> { while (store.reclaim() > 0) { /* Drain bounded pages. */ } });
    }

    private PdkJoinWriter.Peers peers(String operation) {
        return new PdkJoinWriter.Peers() {
            @Override public void record(Map<String, Object> peer, boolean verify) {
                byte[] bytes = JoinStateEncoding.encodeRow(peer);
                store.peer(operation, digest(bytes), bytes, verify);
            }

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
