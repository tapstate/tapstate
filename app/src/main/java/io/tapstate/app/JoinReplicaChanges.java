package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoJoinResultStore.Event;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.RowDelta;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.runtime.engine.join.JoinStateEncoding;
import io.tapstate.runtime.engine.join.JoinStores;
import io.tapstate.runtime.srs.RowKeyV1;
import io.tapstate.runtime.srs.SrsReplicaRows;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsLogRecord;
import io.tapstate.spi.store.SrsModelKey;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/** One ordered writer settles a complete original event before its caller may release a position. */
final class JoinReplicaChanges {
    private static final int LOOKAHEAD_PAGE = 128;
    private final JoinReplicaPreparation prepared;
    private final JoinReplicaFullLoad load;
    private final JoinStores state;
    private final String factAlias;
    private final java.util.List<String> factKeys;
    private final Function<Map<String, Object>, String> identity;
    private final Runnable guard;

    JoinReplicaChanges(JoinReplicaPreparation prepared, JoinReplicaFullLoad load, JoinStores state,
            String factAlias, java.util.List<String> factKeys,
            Function<Map<String, Object>, String> identity, Runnable guard) {
        this.prepared = prepared;
        this.load = load;
        this.state = state;
        this.factAlias = factAlias;
        this.factKeys = factKeys;
        this.identity = identity;
        this.guard = guard;
    }

    /** Verify the original retained record before even attempting the interrupted target effect. */
    java.util.Optional<Envelope> interrupted() {
        return prepared.results().openEvent().map(event -> {
            var source = source(event.stream());
            var record = retained(source, event.sequence());
            if (record.epoch() != event.epoch()) throw unavailable(source, null);
            requireImages(source, record.op(), record.before(), record.after());
            // An interrupted event bypasses the normal input edges on takeover.
            prepared.inputs().forEach((alias, input) -> {
                if (!input.stream().equals(event.stream())) return;
                requireEventKeys(alias, record.before(), record.after(), record.rowDelta());
            });
            var at = new ChainPosition(new SourceOrder(record.epoch(), event.sequence()), record.srcToken());
            return new Envelope(record.op(), record.ts(), event.stream(), record.before(), record.after(),
                    null, Map.of(event.stream(), at)).withRowDelta(record.rowDelta());
        });
    }

    // A hot row can retain trailing zeros that the durable Decimal128 image cannot encode.
    // Match only the scale adjustment required by its coefficient and exponent bounds.
    private static boolean sameStoredValue(Object saved, Object stored) {
        if (Objects.deepEquals(saved, stored)) return true;
        if (saved instanceof BigDecimal hot && stored instanceof BigDecimal durable) {
            int scale = Math.clamp((long) hot.scale() - Math.max(0, hot.precision() - 34), -6111, 6176);
            return durable.scale() == scale && hot.compareTo(durable) == 0;
        }
        if (saved instanceof ConvertedValue a && stored instanceof ConvertedValue b) {
            return Objects.equals(a.valueKind(), b.valueKind()) && Objects.equals(a.originType(), b.originType())
                    && Objects.equals(a.typeDescription(), b.typeDescription())
                    && Objects.equals(a.temporalDescription(), b.temporalDescription())
                    && sameStoredValue(a.value(), b.value());
        }
        if (saved instanceof Map<?, ?> a && stored instanceof Map<?, ?> b)
            return a.keySet().equals(b.keySet()) && a.entrySet().stream()
                    .allMatch(entry -> sameStoredValue(entry.getValue(), b.get(entry.getKey())));
        if (saved instanceof Object[] a && stored instanceof Object[] b && a.length == b.length) {
            for (int i = 0; i < a.length; i++) if (!sameStoredValue(a[i], b[i])) return false;
            return true;
        }
        if (saved instanceof List<?> a && stored instanceof List<?> b && a.size() == b.size()) {
            for (int i = 0; i < a.size(); i++) if (!sameStoredValue(a.get(i), b.get(i))) return false;
            return true;
        }
        return false;
    }

    private static void requireImages(JoinReplicaPreparation.Input input, Op op,
            Map<String, Object> before, Map<String, Object> after) {
        // Sparse updates can omit the old image and keep the stable key in the new one.
        boolean valid = switch (op) {
            case INSERT -> before == null && after != null;
            case UPDATE -> after != null;
            case DELETE -> before != null && after == null;
            default -> false;
        };
        if (!valid) throw unavailable(input, null);
    }

    private void requireEventKeys(String alias, Map<String, Object> before, Map<String, Object> after, RowDelta delta) {
        prepared.matches().requireRecoveryKeys(prepared.pipeline(), alias, before);
        prepared.matches().requireRecoveryKeys(prepared.pipeline(), alias, after);
        // Only attested assignments give dotted names their nested-path meaning.
        if (delta == null || delta.completeImages() || after == null) return;
        for (var path : delta.assignments()) {
            int dot = path.indexOf('.');
            var value = after.get(path);
            if (dot > 0 && value != null) prepared.matches().requireRecoveryKeys(prepared.pipeline(), alias, Map.of(path.substring(0, dot), value));
        }
    }

    private JoinReplicaPreparation.Input source(String stream) {
        return prepared.inputs().values().stream().filter(input -> input.stream().equals(stream))
                .findFirst().orElseThrow(this::unavailable);
    }

    void accept(Envelope change) {
        guard.run();
        var input = source(change.src());
        var order = change.position().order();
        var event = new Event(change.src(), order.epoch(), order.seq());
        var store = prepared.results();
        long floor = input.binding().recoveryAfter().get(input.table());
        var aliases = new LinkedHashSet<String>();
        prepared.inputs().forEach((name, candidate) -> {
            if (candidate.stream().equals(change.src())) aliases.add(name);
        });
        var delta = change.rowDelta();
        // A projected update can omit the assignment paths. Check the original event
        // only if a dotted time with an offset could be part of a nested key.
        boolean projectedClock = change.op() == Op.UPDATE && delta == null && change.after() != null
                && change.after().entrySet().stream().anyMatch(field -> field.getKey().indexOf('.') > 0
                        && JoinReplicaMatches.containsOffsetTime(field.getValue()));
        boolean fact = aliases.contains(factAlias);
        boolean needsOriginal = projectedClock || fact && change.op() == Op.UPDATE && delta == null && change.after() != null;
        if (needsOriginal) {
            // A settled duplicate no longer needs its original log entry, which may have been trimmed.
            if (!store.beginEvent(event, floor, false)) return;
            var original = retained(input, event.sequence());
            if (original.epoch() != event.epoch() || original.op() != change.op()) throw unavailable(input, null);
            delta = original.rowDelta();
        }
        FactChange replacement;
        try {
            requireImages(input, change.op(), change.before(), change.after());
            for (var alias : aliases) requireEventKeys(alias, change.before(), change.after(), delta);
            replacement = fact ? prepareFact(event, change, delta) : null;
        } catch (TapstateException invalid) {
            if (!needsOriginal && !store.beginEvent(event, floor, false)) return;
            throw invalid;
        }
        Withdrawal withdrawal = null;
        if (fact && replacement.old != null && !replacement.old.equals(replacement.next)) {
            var current = state.fact(replacement.old);
            if (current != null) {
                var origin = store.origin(replacement.old).orElse(null);
                if (!olderThanOrigin(origin, event)) {
                    Event successor = null;
                    if (origin == null ? store.checkpoint().scan() > 1 : load.keyedRescan()) {
                        if (!needsOriginal && !store.beginEvent(event, floor, false)) return;
                        successor = retainedReplacement(input, event, replacement.old, current, origin);
                    }
                    withdrawal = new Withdrawal(replacement.old, successor == null ? null : current, successor);
                }
            }
        }
        if (!store.beginEvent(event, floor)) return;
        aliases.remove(factAlias);
        var matches = prepared.matches();
        matches.awaitApplied(aliases, order.seq(), guard);
        if (withdrawal != null) withdrawal.apply();
        if (fact) replaceFact(event, replacement);
        if (!aliases.isEmpty()) matches.withSharedLookup(() -> {
            boolean indexed = (change.op() != Op.UPDATE || change.before() != null)
                    && matches.affected(aliases, change.before(), change.after(), state,
                            (key, row) -> settle(key, row, null));
            if (!indexed) {
                // The prior lookup tuple is absent. Scan the live coverage keys, never the source.
                String previous = null;
                while (true) {
                    var next = store.nextCoveredFact(previous);
                    if (next.isEmpty()) break;
                    previous = next.get();
                    var image = state.fact(previous);
                    if (image == null) throw unavailable();
                    settle(previous, image, null);
                }
            }
        });
        store.finishEvent(event);
    }

    private final class Withdrawal {
        private final String key;
        private final Map<String, Object> image;
        private final Event origin;
        private final byte[] encoded;

        private Withdrawal(String key, Map<String, Object> image, Event origin) {
            this.key = key;
            this.image = image;
            this.origin = origin;
            prepared.matches().requireFactAssociations(prepared.pipeline(), image);
            encoded = image == null ? new byte[0] : JoinStateEncoding.encodeRow(image);
            if (origin != null) prepared.results().requireRecoverySize(key, encoded.length, origin);
        }

        private void apply() {
            guard.run();
            if (!load.encodedFact(key, image, origin, encoded)) throw unavailable();
        }
    }

    private static final class FactChange {
        private final String old;
        private final String next;
        private final Map<String, Object> row;
        private final byte[] encoded;
        private final Event origin;

        private FactChange(String old, String next, Map<String, Object> row, byte[] encoded, Event origin) {
            this.old = old;
            this.next = next;
            this.row = row;
            this.encoded = encoded;
            this.origin = origin;
        }
    }

    private FactChange prepareFact(Event event, Envelope change, RowDelta delta) {
        var before = change.before();
        var row = change.after();
        // Updates without an old key refer to the mirrored row under the current key.
        if (change.op() == Op.UPDATE && missingKey(before)) before = row;
        String old = before == null ? null : identity.apply(before);
        if (change.op() == Op.UPDATE && old != null) {
            var base = state.fact(old);
            if (delta != null && !delta.completeImages()) {
                if (base == null || !sameKey(base.get(delta.stableKey()), row.get(delta.stableKey())))
                    throw unavailable();
                try {
                    row = SrsReplicaRows.applyVerifiedDelta(base, change, delta);
                } catch (SrsReplicaRows.Failure invalid) {
                    throw unavailable(invalid);
                }
            } else if (delta == null && base != null) {
                var merged = new LinkedHashMap<>(base);
                merged.putAll(row);
                change.removed().forEach(merged::remove);
                row = merged;
            }
        }
        prepared.matches().requireFactAssociations(prepared.pipeline(), row);
        String next = row == null ? null : identity.apply(row);
        if (old == null && next == null) throw unavailable();
        byte[] encoded = row == null ? null : JoinStateEncoding.encodeRow(row);
        Event origin = next != null && (!next.equals(old) || load.hasKeyedTarget()) ? event : null;
        if (next != null) prepared.results().requireRecoverySize(next, encoded.length, origin);
        return new FactChange(old, next, row, encoded, origin);
    }

    private void replaceFact(Event event, FactChange change) {
        var next = change.next;
        if (next == null) return;
        var origin = prepared.results().origin(next).orElse(null);
        if (olderThanOrigin(origin, event)) return;
        guard.run();
        // Replaying the same source event can otherwise change a native key's scale.
        // A different source position must still pass the ordinary replacement predicate.
        if (event.equals(origin) && load.hasKeyedTarget()) {
            var saved = state.fact(next);
            if (saved != null && !saved.equals(change.row) && sameStoredValue(saved, change.row)) {
                settle(next, saved, origin);
                return;
            }
        }
        if (!load.encodedFact(next, change.row, change.origin, change.encoded))
            throw unavailable();
    }

    private boolean sameKey(Object previous, Object current) {
        if (io.tapstate.core.event.ConvertedValue.unwrap(previous) == null
                || io.tapstate.core.event.ConvertedValue.unwrap(current) == null) return false;
        try {
            return java.util.Arrays.equals(RowKeyV1.encode(Map.of("key", previous)),
                    RowKeyV1.encode(Map.of("key", current)));
        } catch (RowKeyV1.UnsupportedValueException unsupported) {
            throw new TapstateException(IoError.DOCUMENT_INVALID,
                    Map.of("id", prepared.pipeline(), "field", "join-fact-key"), unsupported);
        }
    }

    private static boolean olderThanOrigin(Event origin, Event event) {
        return origin != null && origin.stream().equals(event.stream()) && origin.sequence() > event.sequence();
    }

    private boolean missingKey(Map<String, Object> before) {
        return before == null || factKeys.stream()
                .anyMatch(key -> io.tapstate.core.event.ConvertedValue.unwrap(before.get(key)) == null);
    }

    /** An interrupted rescan may already contain a later incarnation. Look ahead without moving
     * the consumer or suppressing any intervening change for a different key. */
    private Event retainedReplacement(JoinReplicaPreparation.Input input, Event event,
            String key, Map<String, Object> current, Event origin) {
        String ring = SrsRingbuffer.ringName(input.binding().run().miningChainId(), input.table());
        var log = prepared.stores().log();
        var bounds = log.bounds(ring);
        long through = bounds.largestSequence();
        // A keyed UPDATE records its position for exact retries. Only an insertion or
        // a move to this key proves that the rescan image has already been replaced.
        if (origin != null && through > event.sequence() && origin.sequence() > bounds.trimmedThrough()) {
            var prior = log.load(ring, origin.sequence()).orElse(null);
            if (prior != null && prior.epoch() == origin.epoch()) {
                if (prior.op() == Op.INSERT || prior.op() == Op.UPDATE && !missingKey(prior.before())
                        && !key.equals(identity.apply(prior.before()))) return null;
            }
        }
        long cursor = event.sequence();
        while (cursor < through) {
            guard.run();
            int count = (int) Math.min(LOOKAHEAD_PAGE, through - cursor);
            var page = log.readBatch(ring, cursor + 1, count).records();
            long end = cursor + count;
            long first = cursor + 1;
            while (cursor < end) {
                var row = page.get(++cursor);
                if (row == null) throw unavailable();
                requireImages(input, row.op(), row.before(), row.after());
                boolean found = row.op() == Op.INSERT && key.equals(identity.apply(row.after())) && sameStoredValue(current, row.after());
                // Each model has one contiguous effective range. Prove both ends of every
                // run with identical coordinates, including the exact replacement if found.
                if (cursor == first) verifyModel(input, ring, cursor, row);
                if (found || cursor == end || !sameModel(row, page.get(cursor + 1))) {
                    if (cursor != first) verifyModel(input, ring, cursor, row);
                    if (found) return new Event(event.stream(), row.epoch(), cursor);
                    first = cursor + 1;
                }
            }
        }
        return null;
    }

    private static boolean sameModel(SrsLogRecord row, SrsLogRecord next) {
        return next != null && row.epoch() == next.epoch() && row.schemaVer() == next.schemaVer()
                && java.util.Objects.equals(row.captureFence(), next.captureFence());
    }

    private SrsLogRecord retained(JoinReplicaPreparation.Input input, long sequence) {
        var run = input.binding().run();
        String ring = SrsRingbuffer.ringName(run.miningChainId(), input.table());
        var record = prepared.stores().log().readBatch(ring, sequence, 1).records().get(sequence);
        verifyModel(input, ring, sequence, record);
        return record;
    }

    private void verifyModel(JoinReplicaPreparation.Input input, String ring, long sequence, SrsLogRecord record) {
        if (record == null || record.epoch() < 1 || record.captureFence() == null) throw unavailable(input, null);
        var run = input.binding().run();
        var key = new SrsModelKey(run.miningChainId(), input.table(), run.scope().cacheIncarnation(),
                record.epoch(), record.schemaVer());
        prepared.stores().models().requireEvent(key, ring, sequence, record.captureFence());
    }

    private void settle(String key, Map<String, Object> image, Event origin) {
        guard.run();
        if (!load.fact(key, image, origin)) throw unavailable();
    }

    private TapstateException unavailable() {
        return unavailable(null);
    }

    private TapstateException unavailable(Throwable cause) {
        return unavailable(prepared.inputs().get(factAlias), cause);
    }

    private static TapstateException unavailable(JoinReplicaPreparation.Input input, Throwable cause) {
        return new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE,
                Map.of("chain", input.binding().run().miningChainId()), cause);
    }
}
