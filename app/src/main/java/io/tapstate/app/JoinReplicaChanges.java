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
    java.util.Optional<Envelope> interrupted(String savedFact) {
        return prepared.results().openEvent().map(event -> {
            var source = source(event.stream());
            var record = retained(source, event.sequence());
            if (record.epoch() != event.epoch()) throw unavailable();
            // An interrupted event bypasses the normal input edges on takeover.
            prepared.inputs().forEach((alias, input) -> {
                if (!input.stream().equals(event.stream())) return;
                requireEventKeys(alias, record.before(), record.after(), record.rowDelta());
            });
            var at = new ChainPosition(new SourceOrder(record.epoch(), event.sequence()), record.srcToken());
            var change = new Envelope(record.op(), record.ts(), event.stream(), record.before(), record.after(),
                    null, Map.of(event.stream(), at)).withRowDelta(record.rowDelta());
            if (savedFact != null && prepared.inputs().get(factAlias).stream().equals(event.stream())
                    && !matchesInput(savedFact, event, change)) {
                throw new TapstateException(IoError.DOCUMENT_UNREADABLE,
                        Map.of("id", prepared.pipeline(), "field", "join-recovery-input"), null);
            }
            return change;
        });
    }

    private boolean matchesInput(String fact, Event event, Envelope record) {
        var store = prepared.results();
        var origin = store.recoveryOrigin(fact);
        var input = store.recoveryInput(fact);
        boolean withdrawal = input.length == 0;
        boolean before = hasKey(record.before()) && fact.equals(identity.apply(record.before()));
        boolean after = hasKey(record.after()) && fact.equals(identity.apply(record.after()));
        // A dimension alias can refresh another fact, or a later incarnation already covered.
        boolean refresh = !withdrawal && origin.isEmpty()
                && prepared.inputs().values().stream().filter(i -> i.stream().equals(event.stream())).count() > 1;
        if (!before && !after) return refresh;
        if (refresh && olderThanOrigin(fact, event)) return true;
        // A sparse update with only one key keeps the existing identity.
        if (record.op() == Op.UPDATE && (before && after || !hasKey(record.before()) || !hasKey(record.after())))
            return !withdrawal && origin.isEmpty() && matchesPostimage(input, record);
        // A refresh following the insertion retains its origin in confirmed coverage.
        if (after) return !withdrawal && (origin.filter(event::equals).isPresent()
                || refresh && store.origin(fact).filter(event::equals).isPresent()) && matchesPostimage(input, record);
        if (withdrawal) return origin.isEmpty();
        // Only a later insertion found during a rescan can keep the old side alive.
        if (origin.isEmpty() || event.equals(origin.get())) return false;
        var replacement = retained(source(event.stream()), origin.get().sequence());
        if (replacement.epoch() != origin.get().epoch() || replacement.op() != Op.INSERT) return false;
        requireRecoveryKeys(factAlias, replacement.after());
        return hasKey(replacement.after()) && fact.equals(identity.apply(replacement.after()))
                && sameImage(input, replacement.after());
    }

    private boolean matchesPostimage(byte[] input, Envelope change) {
        var delta = change.rowDelta();
        if (change.op() == Op.INSERT || delta != null && delta.completeImages())
            return sameImage(input, change.after());
        var saved = JoinReplicaFullLoad.decode(prepared.pipeline(), input, "join-recovery-input");
        // Unmarked updates replace only supplied top-level fields, including explicit nulls.
        if (delta == null) return change.after().entrySet().stream().allMatch(field ->
                saved.containsKey(field.getKey()) && sameStoredValue(saved.get(field.getKey()), field.getValue()));
        if (!sameKey(saved.get(delta.stableKey()), change.after().get(delta.stableKey()))) return false;
        // The staged postimage must already contain every attested change.
        try {
            return sameStoredValue(saved, SrsReplicaRows.applyVerifiedDelta(saved, change, delta));
        } catch (SrsReplicaRows.Failure invalid) {
            throw new TapstateException(IoError.DOCUMENT_UNREADABLE,
                    Map.of("id", prepared.pipeline(), "field", "join-recovery-input"), invalid);
        }
    }

    private boolean sameImage(byte[] input, Map<String, Object> after) {
        return java.util.Arrays.equals(input, JoinStateEncoding.encodeRow(after))
                || sameStoredValue(JoinReplicaFullLoad.decode(prepared.pipeline(), input, "join-recovery-input"), after);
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
        if (saved instanceof List<?> a && stored instanceof List<?> b && a.size() == b.size()) {
            for (int i = 0; i < a.size(); i++) if (!sameStoredValue(a.get(i), b.get(i))) return false;
            return true;
        }
        return false;
    }

    private boolean hasKey(Map<String, Object> image) {
        return image != null && factKeys.stream().allMatch(key ->
                io.tapstate.core.event.ConvertedValue.unwrap(image.get(key)) != null);
    }

    private void requireImage(Op op, Map<String, Object> before, Map<String, Object> after) {
        boolean invalid = switch (op) {
            case INSERT -> before != null || after == null;
            case DELETE -> before == null || after != null;
            case UPDATE -> after == null;
            case READ, DDL -> true;
        };
        if (invalid)
            throw new TapstateException(IoError.DOCUMENT_UNREADABLE,
                    Map.of("id", prepared.pipeline(), "field", "join-recovery-input"), null);
    }

    private void requireEventKeys(String alias, Map<String, Object> before, Map<String, Object> after, RowDelta delta) {
        requireRecoveryKeys(alias, before);
        requireRecoveryKeys(alias, after);
        // Only attested assignments give dotted names their nested-path meaning.
        if (delta == null || delta.completeImages() || after == null) return;
        for (var path : delta.assignments()) {
            int dot = path.indexOf('.');
            var value = after.get(path);
            if (dot > 0 && value != null) requireRecoveryKeys(alias, Map.of(path.substring(0, dot), value));
        }
    }

    private void requireRecoveryKeys(String alias, Map<String, Object> row) {
        if (row == null || row.isEmpty()) return;
        if (alias.equals(factAlias)) {
            prepared.matches().requireRecoveryFact(prepared.pipeline(), factKeys, row);
            load.requireSelectedFact(row);
        } else prepared.matches().requireRecoveryKeys(prepared.pipeline(), alias, row);
    }

    private JoinReplicaPreparation.Input source(String stream) {
        return prepared.inputs().values().stream().filter(input -> input.stream().equals(stream))
                .findFirst().orElseThrow(this::unavailable);
    }

    void accept(Envelope change) {
        guard.run();
        var input = source(change.src());
        requireImage(change.op(), change.before(), change.after());
        var order = change.position().order();
        var event = new Event(change.src(), order.epoch(), order.seq());
        var store = prepared.results();
        long floor = input.binding().recoveryAfter().get(input.table());
        var aliases = new LinkedHashSet<String>();
        prepared.inputs().forEach((name, candidate) -> {
            if (candidate.stream().equals(change.src())) aliases.add(name);
        });
        boolean fact = aliases.remove(factAlias);
        var matches = prepared.matches();
        // A refused input must not create an open event that would block signed retirement.
        Runnable apply;
        try {
            apply = prepare(input, event, change, aliases, fact);
        } catch (TapstateException refused) {
            // A duplicate can outlive its retained source image. Only durable settlement
            // lets us ignore a failed preflight, never the absence of a pending write.
            if (!store.alreadySettled(event, floor)) throw refused;
            guard.run();
            return;
        }
        if (!store.beginEvent(event, floor)) return;
        apply.run();
        if (!aliases.isEmpty()) matches.withSharedLookup(() -> {
            boolean indexed = matches.affected(aliases, change.before(), change.after(), state,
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

    private Runnable prepare(JoinReplicaPreparation.Input input, Event event, Envelope change,
            java.util.Set<String> aliases, boolean fact) {
        var delta = change.rowDelta();
        if (delta == null && change.op() == Op.UPDATE
                && (fact || change.after().keySet().stream().anyMatch(path -> path.indexOf('.') > 0))) {
            // The source projection can omit assignment evidence. Read the exact retained event once.
            var original = retained(input, event.sequence());
            if (original.epoch() != event.epoch() || original.op() != change.op()) throw unavailable();
            delta = original.rowDelta();
        }
        for (var alias : aliases) requireEventKeys(alias, change.before(), change.after(), delta);
        prepared.matches().awaitApplied(aliases, event.sequence(), guard);
        return fact ? prepareFact(input, event, change, delta) : () -> {};
    }

    private Runnable prepareFact(JoinReplicaPreparation.Input input, Event event, Envelope change, RowDelta delta) {
        var before = change.before();
        // A move or deletion can retract the old projection before the new row is considered.
        requireRecoveryKeys(factAlias, before);
        var row = change.after();
        // Updates without an old key refer to the mirrored row under the current key.
        if (change.op() == Op.UPDATE && (before == null || factKeys.stream()
                .anyMatch(key -> io.tapstate.core.event.ConvertedValue.unwrap(change.before().get(key)) == null)))
            before = row;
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
        // Check the final image before settling either side of a key move.
        requireRecoveryKeys(factAlias, row);
        String next = row == null ? null : identity.apply(row);
        if (old == null && next == null) throw unavailable();
        var current = old != null && !old.equals(next) ? state.fact(old) : null;
        boolean withdraw = current != null && !olderThanOrigin(old, event);
        var replacement = withdraw ? retainedReplacement(input, event, old, current) : null;
        var image = row;
        return () -> {
            if (withdraw) settle(old, replacement == null ? null : current, replacement);
            if (next != null && !olderThanOrigin(next, event)) settle(next, image, next.equals(old) ? null : event);
        };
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

    private boolean olderThanOrigin(String fact, Event event) {
        var origin = prepared.results().origin(fact).orElse(null);
        return origin != null && origin.stream().equals(event.stream()) && origin.sequence() > event.sequence();
    }

    /** An interrupted rescan may already contain a later incarnation. Look ahead without moving
     * the consumer or suppressing any intervening change for a different key. */
    private Event retainedReplacement(JoinReplicaPreparation.Input input, Event event,
            String key, Map<String, Object> current) {
        var results = prepared.results();
        if (results.checkpoint().scan() <= 1 || results.origin(key).isPresent()) return null;
        String ring = SrsRingbuffer.ringName(input.binding().run().miningChainId(), input.table());
        long through = prepared.stores().log().bounds(ring).largestSequence();
        long cursor = event.sequence();
        while (cursor < through) {
            guard.run();
            int count = (int) Math.min(LOOKAHEAD_PAGE, through - cursor);
            var page = prepared.stores().log().readBatch(ring, cursor + 1, count).records();
            long end = cursor + count;
            long first = cursor + 1;
            while (cursor < end) {
                var row = page.get(++cursor);
                if (row == null) throw unavailable();
                requireImage(row.op(), row.before(), row.after());
                if (row.op() == Op.INSERT) requireRecoveryKeys(factAlias, row.after());
                boolean found = row.op() == Op.INSERT && key.equals(identity.apply(row.after()))
                        && sameStoredValue(current, row.after());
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
        requireImage(record.op(), record.before(), record.after());
        return record;
    }

    private void verifyModel(JoinReplicaPreparation.Input input, String ring, long sequence, SrsLogRecord record) {
        if (record == null || record.epoch() < 1 || record.captureFence() == null) throw unavailable();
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
        return new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE,
                Map.of("chain", prepared.inputs().get(factAlias).binding().run().miningChainId()), cause);
    }
}
