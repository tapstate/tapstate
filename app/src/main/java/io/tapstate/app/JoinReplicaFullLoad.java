package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoJoinResultStore;
import io.tapstate.adapters.mongostore.MongoJoinResultStore.Change;
import io.tapstate.adapters.mongostore.MongoJoinResultStore.Effect;
import io.tapstate.adapters.pdk.ConnectorError;
import io.tapstate.adapters.pdk.PdkJoinWriter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.RowValueError;
import io.tapstate.runtime.engine.join.JoinStateEncoding;
import io.tapstate.spi.sink.internal.SourceNumbers;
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
    private List<JoinReplicaFullLoad> targets = List.of(this);

    void onFailure(java.util.function.Consumer<io.tapstate.core.common.FailureFact> observer) {
        targets.forEach(target -> target.writer.onFailure(observer));
    }

    boolean hasKeyedTarget() {
        return targets.stream().anyMatch(target -> !target.keys.isEmpty());
    }

    void coordinate(List<JoinReplicaFullLoad> peers) {
        var all = new java.util.ArrayList<>(peers);
        all.add(this);
        var coordinated = List.copyOf(all);
        store.coordinate(peers.stream().map(peer -> peer.store).toList());
        targets = coordinated;
    }

    JoinReplicaFullLoad(String pipeline, JoinReplicaMatches matches, MongoJoinResultStore store, List<String> keys,
            PdkJoinWriter writer, Executor cleanup, JoinStores privateState) {
        this.privateState = privateState;
        this.pipeline = pipeline;
        this.matches = matches;
        this.store = store;
        this.keys = List.copyOf(keys);
        if (keys.isEmpty()) store.useCountedIdentity(bytes -> identityImage(resultRow(bytes), bytes),
                (identity, bytes) -> requireIdentity(identity, countedKey(resultRow(bytes), bytes)));
        else store.checkKeyedReplacements((prior, next) -> {
            var previous = resultRow(prior);
            var proposed = resultRow(next);
            requireIdentity(selectedIdentity(proposed), selectedIdentity(previous));
            writer.requireSameKey(previous, proposed);
        });
        if (!keys.isEmpty()) store.checkOtherOwner(this::checkOtherOwner);
        this.writer = writer;
        this.cleanup = cleanup;
    }

    /** On recovery, finish the original open fact before the next scan. A null image requires
     * independent proof of deletion at the retained position, including any source-key reuse. */
    boolean resume(String instance, Map<String, Object> image) {
        for (var target : targets) {
            target.store.pending().ifPresent(effect -> target.apply(effect, Delivery.REPLAY));
            target.store.restartFact(instance);
        }
        return stageReplacement(instance, image) && finishReplacement(instance, image);
    }

    /** Finish the interrupted head before the new traversal can consume its first input. */
    long beginScan() {
        var saved = store.checkpoint();
        if (saved.fact() != null) {
            var input = store.recoveryInput(saved.fact());
            var image = input.length == 0 ? null : decode(pipeline, input, "join-recovery-input");
            matches.requireFactAssociations(pipeline, image);
            if (!resume(saved.fact(), image)) throw refused();
        }
        long scan = saved.complete() ? saved.scan() : store.startScan().scan();
        if (saved.complete()) scheduleCleanup();
        return scan;
    }

    boolean fact(String instance, Map<String, Object> image) {
        return fact(instance, image, null);
    }

    boolean fact(String instance, Map<String, Object> image, MongoJoinResultStore.Event origin) {
        matches.requireFactAssociations(pipeline, image);
        return encodedFact(instance, image, origin, image == null ? new byte[0] : JoinStateEncoding.encodeRow(image), false);
    }

    boolean encodedFact(String instance, Map<String, Object> image, MongoJoinResultStore.Event origin, byte[] encoded,
            boolean update) {
        var initial = store.beginInitialFact(instance, encoded, origin, update);
        try {
            if (!stageReplacement(instance, image)) return false;
        } catch (TapstateException failure) {
            if (failure instanceof NumericOwnerConflict || failure.code() == RowValueError.DECIMAL_NOT_EXACT || failure.code() == IoError.DOCUMENT_TOO_LARGE
                    || failure.code() == ConnectorError.TARGET_IDENTITY_CHECK_FAILED
                    && "target key equivalence conflict".equals(failure.args().get("detail"))) {
                try {
                    initial.discardUnissued();
                } catch (TapstateException unproven) {
                    failure.addSuppressed(unproven);
                }
            }
            throw failure;
        }
        return finishReplacement(instance, image);
    }

    // Only one consecutive run is retained. Repeated values separated by other results
    // are still combined by the store. A keyed duplicate must reach the collision check.
    private final class Contributions {
        private Change run;

        void add(Change next) {
            if (next.keyed()) {
                offer(next);
            } else if (run != null && java.util.Arrays.equals(run.row(), next.row())) {
                run = new Change(run.fact(), run.identity(), run.row(), Math.incrementExact(run.count()), false);
            } else {
                flush();
                run = next;
            }
        }

        void flush() {
            if (run != null) offer(run);
            run = null;
        }
    }

    private void offer(Change change) {
        if (store.stage(change) == MongoJoinResultStore.Stage.FULL) {
            drainCandidates();
            if (store.stage(change) != MongoJoinResultStore.Stage.ACCEPTED) throw refused();
        }
    }

    private boolean stageReplacement(String instance, Map<String, Object> image) {
        List<Long> rejected = null;
        while (image != null && !stageFact(instance, image)) {
            // A rejected view may have delivered pages. Discard every peer's attempt
            // before retrying with fresh counters and the original fact.
            targets.forEach(target -> target.store.restartFact(instance));
            var readable = matches.awaitSnapshot();
            // The write may have settled before the control read. A second refusal at
            // the same readable revisions has no evidence of a concurrent writer.
            if (readable.equals(rejected)) return false;
            rejected = readable;
        }
        // A rejected read may have settled pages. Only a complete view proves absence.
        for (var target : targets) target.drainCandidates();
        return true;
    }

    private boolean finishReplacement(String instance, Map<String, Object> image) {
        for (var target : targets) target.retractStale();
        matches.persist(privateState, instance, image);
        store.confirmPrivate(instance, image != null);
        return true;
    }

    private boolean stageFact(String instance, Map<String, Object> image) {
        var groups = targets.stream().map(target -> target.new Contributions()).toList();
        boolean accepted = matches.enumerate(image, result -> {
            var row = result.projection();
            byte[] keyed = null;
            Change counted = null;
            for (int index = 0; index < targets.size(); index++) {
                var target = targets.get(index);
                if (target.keys.isEmpty()) {
                    if (counted == null) {
                        byte[] payload = countedImage(row);
                        counted = new Change(instance, countedKey(row, payload), payload, 1, false);
                    }
                    groups.get(index).add(counted);
                } else {
                    if (keyed == null) keyed = JoinStateEncoding.encodeRow(row);
                    groups.get(index).add(target.keyedChange(instance, row, keyed));
                }
            }
        });
        if (accepted) groups.forEach(Contributions::flush);
        return accepted;
    }

    private static byte[] countedImage(Map<String, Object> row) {
        var image = new LinkedHashMap<>(row);
        image.replaceAll((field, value) -> PdkJoinWriter.countedValue(value));
        return JoinStateEncoding.encodeRow(image);
    }

    // The ordered prefix addresses the logical group. The suffix keeps a separate
    // contribution and replay identity for every distinct delivery image.
    private static String countedKey(Map<String, Object> row, byte[] payload) {
        var logical = identityImage(row, payload);
        var group = digest(logical);
        return group + ":" + (logical == payload ? group : digest(payload));
    }

    private static byte[] identityImage(Map<String, Object> row, byte[] payload) {
        Map<String, Object> identity = null;
        for (var field : row.entrySet()) {
            var value = logicalValue(field.getValue());
            if (value != field.getValue()) {
                if (identity == null) identity = new LinkedHashMap<>(row);
                identity.put(field.getKey(), value);
            }
        }
        return identity == null ? payload : countedImage(identity);
    }

    // Counted and selected result keys share the exact Double expansion visible on readback.
    private static Object logicalValue(Object value) {
        var raw = value;
        while (raw instanceof ConvertedValue carrier) raw = carrier.value();
        if (raw instanceof Float number) raw = number.doubleValue();
        if (raw instanceof java.time.Instant) return raw;
        if (raw instanceof Map<?, ?> map) {
            // Target readback compares JSON objects by field name, independently of insertion order.
            var result = new java.util.TreeMap<String, Object>();
            map.forEach((key, child) -> result.put((String) key, logicalValue(child)));
            return result;
        }
        if (raw instanceof Object[] array) return java.util.Arrays.stream(array).map(JoinReplicaFullLoad::logicalValue).toArray();
        if (raw instanceof List<?> list) return list.stream().map(JoinReplicaFullLoad::logicalValue).toList();
        // The target compares all finite numbers by value, including bare BSON
        // dimension leaves and their carried counterparts in a fact.
        if (raw instanceof Number number) {
            if (number instanceof Double d && !Double.isFinite(d)
                    || number instanceof Float f && !Float.isFinite(f)) return number.doubleValue();
            if (number instanceof Long) return number;
            if (number instanceof Integer || number instanceof Short || number instanceof Byte) return number.longValue();
            var decimal = new java.math.BigDecimal(number.toString()).stripTrailingZeros();
            if (decimal.scale() <= 0 && !SourceNumbers.preserveInteger(decimal))
                return decimal.longValue();
            return decimal;
        }
        return PdkJoinWriter.contributionValue(value);
    }

    private Change keyedChange(String instance, Map<String, Object> row, byte[] payload) {
        return new Change(instance, selectedIdentity(row), payload, 1, true);
    }

    private String selectedIdentity(Map<String, Object> row) {
        var selected = new LinkedHashMap<String, Object>();
        for (var key : keys) {
            if (row.get(key) == null)
                throw new TapstateException(IoError.JOIN_RESULT_KEY_CONFLICT, Map.of("pipeline", pipeline), null);
            selected.put(key, logicalValue(row.get(key)));
        }
        return digest(JoinStateEncoding.encodeRow(selected));
    }

    private static final class NumericOwnerConflict extends TapstateException {
        NumericOwnerConflict(String pipeline) {
            super(IoError.JOIN_RESULT_KEY_CONFLICT, Map.of("pipeline", pipeline), null);
        }
    }

    // Only classify a proven collision with another active owner, never a duplicate in this page.
    private void checkOtherOwner(byte[] previous, byte[] candidate) {
        if (keys.size() != 1) return;
        var key = keys.getFirst();
        var a = physicalNumber(resultRow(previous).get(key));
        var b = physicalNumber(resultRow(candidate).get(key));
        if (expandedPair(a, b) || expandedPair(b, a)) throw new NumericOwnerConflict(pipeline);
    }

    private static Object physicalNumber(Object value) {
        while (value instanceof ConvertedValue carrier) {
            if ("TapFloatValue".equals(carrier.valueKind()) && carrier.value() instanceof Number number)
                return number.floatValue();
            if ("Float32".equals(carrier.valueKind()) && SourceNumbers.marked(carrier))
                return SourceNumbers.restore(carrier);
            value = carrier.value();
        }
        return value;
    }

    private static boolean expandedPair(Object source, Object expansion) {
        if (source instanceof Float f && expansion instanceof Double d)
            return Float.isFinite(f) && Double.compare(f.doubleValue(), d) == 0;
        return source instanceof java.math.BigInteger integer && integer.bitLength() >= Long.SIZE
                && expansion instanceof java.math.BigDecimal decimal && new java.math.BigDecimal(integer).compareTo(decimal) == 0;
    }

    private void drainCandidates() {
        for (var next = store.staged(); next.isPresent(); next = store.staged())
            apply(store.dispatch(next.get()), Delivery.FRESH);
    }

    private void retractStale() {
        for (var old = store.stale(); old.isPresent(); old = store.stale())
            apply(store.dispatch(old.get()), Delivery.FRESH);
    }

    private Map<String, Object> resultRow(byte[] bytes) {
        var row = decode(pipeline, bytes, "join-results");
        if (matches.missingOutput(row) || keys.stream().anyMatch(key -> row.get(key) == null))
            throw new TapstateException(IoError.DOCUMENT_UNREADABLE,
                    Map.of("id", pipeline, "field", "join-results"), null);
        return row;
    }

    private static Map<String, Object> decode(String pipeline, byte[] bytes, String field) {
        try {
            return JoinStateEncoding.decodeRow(bytes);
        } catch (TapstateException failure) {
            if (failure.code() != IoError.DOCUMENT_UNREADABLE) throw failure;
            throw new TapstateException(IoError.DOCUMENT_UNREADABLE,
                    Map.of("id", pipeline, "field", field), failure);
        }
    }

    private void requireIdentity(String expected, String actual) {
        if (!expected.equals(actual))
            throw new TapstateException(IoError.DOCUMENT_UNREADABLE,
                    Map.of("id", pipeline, "field", "join-results"), null);
    }

    private enum Delivery { FRESH, REPLAY }

    private void apply(Effect effect, Delivery delivery) {
        if (effect.keyed() != !keys.isEmpty()) throw refused();
        var row = resultRow(effect.row());
        // Both live withdrawals and interrupted effects load an image from storage.
        // Verify it belongs to this contribution before mutating peers or the target.
        var identity = effect.keyed() ? selectedIdentity(row) : countedKey(row, effect.row());
        requireIdentity(effect.identity(), identity);
        var replacement = effect.keyed() ? store.keyedBeforeImage(effect.operation())
                .map(before -> new PdkJoinWriter.Replacement(resultRow(before.row()), before.acknowledged()))
                .orElse(null) : null;
        if (replacement != null) {
            requireIdentity(effect.identity(), selectedIdentity(replacement.prior()));
            if (delivery == Delivery.REPLAY) writer.requireSameKey(replacement.prior(), row);
        }
        // Only a resumed operation can have surviving comparison markers.
        if (delivery == Delivery.REPLAY && !effect.keyed()) store.clearPeers(effect.operation());
        var peers = peers(effect, delivery);
        writer.reconcile(row, effect.desired(), peers, peers::checkFence, replacement);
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
        cleanup.execute(() -> {
            for (var target : targets) while (target.store.reclaimPage()) { /* Drain bounded pages. */ }
        });
    }

    private interface DispatchPeers extends PdkJoinWriter.CountedPeers {
        void checkFence();
    }

    private DispatchPeers peers(Effect effect, Delivery delivery) {
        var operation = effect.operation();
        return new DispatchPeers() {
            private boolean shared;

            @Override public void checkFence() {
                shared = store.requirePendingAndCheckShared(operation);
            }

            @Override public void record(Map<String, Object> peer, boolean verify) {
                var image = canonical(matches.peerImage(peer));
                byte[] bytes = countedImage(image);
                store.peer(operation, countedKey(image, bytes), bytes, verify);
            }

            private MongoJoinResultStore.ConfirmedCount confirmed;

            private MongoJoinResultStore.ConfirmedCount confirmed() {
                if (confirmed == null) confirmed = store.confirmedCount(operation);
                return confirmed;
            }

            @Override public boolean owns(long observed, java.util.function.Predicate<Map<String, Object>> samePredicate) {
                // An empty lookup can repair an exclusive image. Another fact still owns
                // at least one occurrence even after a successful commit without a receipt.
                if (observed == 0) return !shared;
                var prior = confirmed();
                if (observed <= prior.total()) {
                    // Identical images share a predicate. A replay may also observe the
                    // proposed total if the transaction committed just before a crash.
                    return !prior.shared() || observed == prior.total()
                            || delivery == Delivery.REPLAY && observed == effect.desired();
                }
                if (delivery != Delivery.REPLAY || observed != effect.desired()) return false;
                // A commit may have succeeded before the receipt was recorded. Only this
                // ambiguous case needs to rule out other owners under the target codec.
                var identity = effect.identity();
                var prefix = effect.keyed() ? identity : identity.substring(0, identity.indexOf(':') + 1);
                String after = null;
                while (true) {
                    var page = store.countedImages(operation, after);
                    if (page.isEmpty()) return true;
                    for (var candidate : page) {
                        if (candidate.identity().startsWith(prefix)) continue;
                        var bytes = candidate.before();
                        var image = resultRow(bytes);
                        requireIdentity(candidate.identity(), effect.keyed() ? selectedIdentity(image) : countedKey(image, bytes));
                        if (samePredicate.test(image)) return false;
                    }
                    after = page.getLast().identity();
                }
            }

            @Override public java.util.OptionalLong confirmedCount(long min, long max) {
                long prior = confirmed().total();
                // An interrupted transaction can commit without a receipt. If the observed
                // range admits both counts, the predicates may address disjoint rows.
                if (delivery == Delivery.REPLAY && prior != effect.desired() && min <= effect.desired() && effect.desired() <= max) {
                    if (min <= prior && prior <= max) return java.util.OptionalLong.empty();
                    return java.util.OptionalLong.of(effect.desired());
                }
                return java.util.OptionalLong.of(prior);
            }

            @Override public PdkJoinWriter.Peer variant(String after) {
                return store.nextVariant(operation, after).map(peer -> {
                    var bytes = peer.before();
                    var image = resultRow(bytes);
                    requireIdentity(peer.identity(), countedKey(image, bytes));
                    return new PdkJoinWriter.Peer(peer.identity(), image, peer.count());
                }).orElse(null);
            }

            private MongoJoinResultStore.Peer lastMatch;

            @Override public boolean recordConfirmed(java.util.function.Predicate<Map<String, Object>> matches,
                    boolean verify) {
                if (lastMatch != null && recordIfMatching(lastMatch, matches, verify)) return true;
                String after = null;
                while (true) {
                    var page = store.countedImages(operation, after);
                    if (page.isEmpty()) return false;
                    for (var candidate : page) {
                        if (lastMatch != null && candidate.identity().equals(lastMatch.identity())) continue;
                        if (recordIfMatching(candidate, matches, verify)) return true;
                    }
                    after = page.getLast().identity();
                }
            }

            private boolean recordIfMatching(MongoJoinResultStore.Peer candidate,
                    java.util.function.Predicate<Map<String, Object>> matches, boolean verify) {
                var bytes = candidate.before();
                var image = resultRow(bytes);
                requireIdentity(candidate.identity(), countedKey(image, bytes));
                if (!matches.test(image)) return false;
                if (!store.tryConfirmedPeer(operation, candidate, verify)) return false;
                lastMatch = candidate;
                return true;
            }

            @Override public void validate() { store.validatePeers(operation); }

            @Override public PdkJoinWriter.Peer next(String after) {
                return store.nextPeer(operation, after).map(peer -> new PdkJoinWriter.Peer(peer.identity(),
                        resultRow(peer.before()), peer.count())).orElse(null);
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

    @Override public void close() {
        RuntimeException failure = null;
        for (var target : targets) {
            try { target.writer.close(); }
            catch (RuntimeException error) { if (failure == null) failure = error; else failure.addSuppressed(error); }
        }
        if (failure != null) throw failure;
    }

    private TapstateException refused() {
        return new TapstateException(IoError.JOIN_TARGET_UNPROVEN, Map.of("pipeline", pipeline), null);
    }
}
