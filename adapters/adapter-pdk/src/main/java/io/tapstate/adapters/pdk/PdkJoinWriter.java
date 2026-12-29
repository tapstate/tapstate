package io.tapstate.adapters.pdk;

import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapDateTimeValue;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapstate.core.common.FailureFact;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.ConvertedValue;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Predicate;

/** One exclusive prepared handle. Never share its transaction context with another sink lane. */
public final class PdkJoinWriter implements AutoCloseable {
    private final PdkConnector connector;
    private final java.util.function.Supplier<TapTable> descriptor;
    private final String tableId;
    // One descriptor stays pinned for the whole exclusive lookup, transaction and verification.
    private TapTable active;
    private final List<String> fields;
    private final List<String> keys;
    private final Runnable close;
    private boolean stopped;
    private Consumer<FailureFact> failureObserver;

    /** Capture the failing target's redacted parameters before releasing its connector. */
    public void onFailure(Consumer<FailureFact> observer) {
        failureObserver = observer;
    }

    PdkJoinWriter(PdkConnector connector, TapTable table, List<String> fields, List<String> keys, Runnable close) {
        this.connector = connector;
        this.tableId = table.getId();
        this.fields = List.copyOf(fields);
        this.keys = List.copyOf(keys);
        this.close = close;
        table.setLogicPrimaries(keys.isEmpty() ? fields : keys);
        descriptor = connector.runtimeModels.table(connector, table, ConnectorError.WRITE_FAILED, value -> value);
        var hooks = connector.functions();
        if (hooks.getTransactionBeginFunction() == null || hooks.getTransactionCommitFunction() == null
                || hooks.getTransactionRollbackFunction() == null || hooks.getWriteRecordFunction() == null
                || hooks.getQueryByAdvanceFilterFunction() == null) throw refused("incomplete transactional lookup");
    }

    void checkTarget(io.tapstate.spi.sink.TargetTable target, boolean firstUse, MongoCatalogFallback fallback)
            throws Throwable {
        PdkSinkKeyConstraints.validateMatchFieldNames(connector.connectorId(), target);
        var catalog = PdkSinkKeyConstraints.joinConstraints(connector, target, fallback);
        if (!compatible(catalog, keys)) {
            throw refused("incompatible Join constraints, migrate the table or select a compatible target");
        }
        if (!firstUse) return;
        connector.requireActive();
        var filter = TapAdvanceFilter.create().match(DataMap.create()).limit(1).batchSize(1);
        connector.functions().getQueryByAdvanceFilterFunction().query(connector.context(), filter, descriptor.get(), result -> {
            if (result.getError() != null) throw refused("cannot confirm empty Join target");
            if (!result.getResults().isEmpty())
                throw refused("existing Join rows, migrate the table or select an empty compatible target");
        });
        connector.requireActive();
        if (!connector.isAlive()) throw refused("target lookup interrupted");
    }

    static boolean compatible(io.tapstate.spi.sink.TargetKeyConstraints catalog, List<String> key) {
        if (!catalog.provesTableWideUniqueness() || !catalog.exactScalarEquality()) return false;
        for (var unique : catalog.uniqueKeys()) {
            if (catalog.generatedDocumentIdentity() && unique.equals(List.of("_id"))) continue;
            if (key.isEmpty() || !unique.containsAll(key)) return false;
        }
        return true;
    }

    public interface Peers {
        void record(Map<String, Object> peer, boolean verify);
        default boolean recordConfirmed(Predicate<Map<String, Object>> matches, boolean verify) { return false; }
        default void validate() {}
        Peer next(String after);
    }

    /** Other committed representations of the same logical result, in stable order. */
    public interface CountedPeers extends Peers {
        Peer variant(String after);
        java.util.OptionalLong confirmedCount(long min, long max);
        boolean owns(long observed, Predicate<Map<String, Object>> samePredicate);
    }

    public record Peer(String identity, Map<String, Object> image, long count) {}

    /** A receipt suppresses a second replacement, but not validation of the native predicate. */
    public record Replacement(Map<String, Object> prior, boolean acknowledged) {}

    /** The dispatch fence is checked inside the serialized interval, including on replay. */
    public void reconcile(Map<String, Object> projection, long desired, Peers peers, Runnable fence) {
        reconcile(projection, desired, peers, fence, null);
    }

    public synchronized void reconcile(Map<String, Object> projection, long desired, Peers peers, Runnable fence,
            Replacement replacement) {
        try {
            if (stopped || desired < 0 || !keys.isEmpty() && desired > 1 || !projection.keySet().containsAll(fields))
                throw refused("invalid Join dispatch");
            connector.underLoader(() -> {
                fence.run();
                active = descriptor.get();
                var encoded = targetRow(projection);
                // Admission may have used a model that has since been evicted.
                var prior = replacement == null ? null : replacement.prior();
                if (prior != null && !unchangedKey(prior, projection))
                    requireSamePredicate(targetRow(prior), encoded);
                var previous = replacement == null || replacement.acknowledged() ? null : prior;
                var current = new Group();
                long siblings = variants(encoded, peers, current, false);
                read(projection, encoded, peers, false, current);
                if (current.sample != null) siblings = variants(encoded, peers, current, false);
                long required = addCount(desired, siblings);
                if (keys.isEmpty() && current.total != current.exact) peers.validate();
                if (!keys.isEmpty() && current.total > 1)
                    throw refused("another row occupies the selected key");
                // An unrelated logical result can encode to exactly the same native predicate.
                // A matching lookup alone cannot transfer ownership of those rows.
                long observed = keys.isEmpty() ? current.exact - siblings : current.total;
                if (observed < 0) throw refused("target key equivalence conflict");
                if ((observed > 0 || keys.isEmpty()) && peers instanceof CountedPeers counted
                        && !counted.owns(observed, candidate -> {
                            var other = targetRow(candidate);
                            return (keys.isEmpty() ? fields : keys).stream().allMatch(field ->
                                    sameValue(encoded.get(field), other.get(field), Comparison.RESULT_KEY));
                        })) throw refused("target key equivalence conflict");
                // Before either confirming or replacing a shared group, account
                // for this contribution independently of the retained sibling total.
                if (siblings > 0 && peers instanceof CountedPeers counted
                        && counted.confirmedCount(observed, observed).orElse(-1) != observed)
                    throw refused("target key equivalence conflict");
                // Logical readback cannot prove delivery of a changed width or zone. A settled
                // contribution with identical bytes still takes the lookup-only replay path.
                if (previous == null && current.exact == required && (keys.isEmpty() || current.total == desired)) {
                    if (current.total != current.exact) {
                        read(projection, encoded, peers, true);
                        if (peers.next(null) != null) throw refused("unconfirmed target peers");
                    }
                    return null;
                }
                var functions = connector.functions();
                connector.requireActive();
                functions.getTransactionBeginFunction().begin(connector.context());
                try {
                    // Some connectors remove one occurrence, others remove the entire group.
                    // Repeating the same deletion before any insert covers both behaviors.
                    for (long i = 0; i < current.total; i++) {
                        write(TapDeleteRecordEvent.create().table(tableId).before(
                                targetRow(previous == null ? projection : previous)));
                    }
                    for (var peer = peers.next(null); peer != null; peer = peers.next(peer.identity()))
                        insert(peer.image(), peer.count());
                    if (required != desired) variants(encoded, peers, current, true);
                    insert(projection, desired);
                    fence.run();
                    connector.requireActive();
                    functions.getTransactionCommitFunction().commit(connector.context());
                } catch (Throwable failure) {
                    try { functions.getTransactionRollbackFunction().rollback(connector.context()); }
                    catch (Throwable rollback) {
                        failure.addSuppressed(rollback);
                        // Identify a failed transactional fence independently of its domain code.
                        // Connector failures are projected by report() below.
                        if (failureObserver != null && failure instanceof TapstateException coded
                                && !(coded.code() instanceof ConnectorError))
                            failureObserver.accept(new FailureFact(coded));
                    }
                    throw failure;
                }
                var after = read(projection, encoded, peers, true);
                if (after.exact != required || peers.next(null) != null) throw refused("unconfirmed Join result");
                return null;
            });
        } catch (Throwable failure) {
            throw report(failure);
        } finally {
            active = null;
        }
    }

    // A custom reverse codec can map equivalent logical keys to different native identifiers.
    // Only compare their converted forms here. No target lookup or write is permitted.
    public synchronized void requireSameKey(Map<String, Object> prior, Map<String, Object> next) {
        if (unchangedKey(prior, next)) return;
        try {
            connector.underLoader(() -> {
                active = descriptor.get();
                requireSamePredicate(targetRow(prior), targetRow(next));
                return null;
            });
        } catch (Throwable failure) {
            throw report(failure);
        } finally {
            active = null;
        }
    }

    private boolean unchangedKey(Map<String, Object> prior, Map<String, Object> next) {
        return keys.stream().allMatch(key -> sameDelivery(prior.get(key), next.get(key)));
    }

    private void requireSamePredicate(Map<String, Object> previous, Map<String, Object> replacement) {
        for (var key : keys) {
            if (previous.get(key) == null || !sameKeyPredicate(previous.get(key), replacement.get(key)))
                throw refused("target key equivalence conflict");
        }
    }

    private TapstateException report(Throwable failure) {
        stopped = true;
        var reported = failure instanceof TapstateException coded ? coded : PdkSinkWriter.writeFailed(connector.connectorId(), failure);
        if (failureObserver != null && reported.code() instanceof ConnectorError) {
            // A connector exception can quote a complete record in its message or cause chain.
            var visible = reported;
            if (reported.code() == ConnectorError.WRITE_FAILED)
                visible = reported.withoutCause(Map.of("connector", connector.connectorId(), "detail", "Join target operation failed"));
            else if (reported.getSuppressed().length != 0)
                visible = reported.withoutCause(reported.args());
            var fact = connector.failureFact(visible);
            failureObserver.accept(new FailureFact(reported, fact.diagnostic(), fact.publicFailure()));
        }
        return reported;
    }

    // A target may expose all integers as Long or all offsets as one instant. Rebuild
    // the group from its frozen contributions, never by guessing types from readback.
    private long variants(Map<String, Object> encoded, Peers peers, Group current, boolean write) throws Throwable {
        if (!keys.isEmpty() || !(peers instanceof CountedPeers counted)) return 0;
        long count = 0;
        int index = 0;
        long candidates = 0;
        boolean partial = false;
        var possible = new java.util.BitSet(0);
        // The intent freezes this ordered scan. Only retain positions, never sibling payloads.
        for (var variant = counted.variant(null); variant != null; variant = counted.variant(variant.identity())) {
            int position = index++;
            if (write) {
                if (current.covered.get(position)) insert(variant.image(), variant.count());
                continue;
            }
            var nativeRow = targetRow(variant.image());
            if (!fields.stream().allMatch(field -> sameValue(encoded.get(field), nativeRow.get(field), Comparison.RESULT_KEY)))
                continue;
            if (!fields.stream().allMatch(field -> sameKeyPredicate(encoded.get(field), nativeRow.get(field)))) {
                // An ordered document predicate can leave an equivalent sibling untouched.
                current.ambiguous = true;
                if (current.sample == null) continue;
                var overlap = readbackOverlap(nativeRow, current);
                if (overlap != Overlap.NONE) {
                    partial |= overlap == Overlap.PARTIAL;
                    possible.set(position);
                    candidates = addCount(candidates, variant.count());
                }
                continue;
            }
            current.covered.set(position);
            count = addCount(count, variant.count());
        }
        if (candidates == 0) return count;
        // Strict predicates can find disjoint groups with indistinguishable readback.
        // First account for the current image. Only complete overlap can include peers.
        long max = current.exact - count;
        if (max < 0) throw refused("target key equivalence conflict");
        long min = max - candidates;
        long own = counted.confirmedCount(min, max).orElseThrow(() -> refused("target key equivalence conflict"));
        if (own == max) return count;
        if (partial || own != min) throw refused("target key equivalence conflict");
        current.covered.or(possible);
        return addCount(count, candidates);
    }

    // The admitted scalar equality contract covers signed integers. Decimal scale,
    // floating point, clock and document representations may select different rows.
    private static boolean sameKeyPredicate(Object left, Object right) {
        return signedInteger(left) && signedInteger(right)
                ? ((Number) left).longValue() == ((Number) right).longValue()
                : sameDelivery(left, right);
    }

    private static boolean signedInteger(Object value) {
        return value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long;
    }

    // A reverse codec can observe both the field order and the carrier around a document.
    private static boolean sameDelivery(Object left, Object right) {
        return sameValue(left, right, Comparison.DELIVERY);
    }

    private enum Comparison { DELIVERY, READBACK, RESULT_KEY, CONFIRMED }

    private static boolean sameValue(Object left, Object right, Comparison comparison) {
        if (left == right) return true;
        if (comparison == Comparison.DELIVERY && left instanceof ConvertedValue a && right instanceof ConvertedValue b) {
            return Objects.equals(a.originType(), b.originType()) && Objects.equals(a.valueKind(), b.valueKind())
                    && Objects.equals(a.typeDescription(), b.typeDescription())
                    && Objects.equals(a.temporalDescription(), b.temporalDescription())
                    && sameDelivery(a.value(), b.value());
        }
        if (left instanceof Map<?, ?> a && right instanceof Map<?, ?> b) {
            if (a.size() != b.size()) return false;
            var other = b.entrySet().iterator();
            for (var entry : a.entrySet()) {
                var peer = other.next();
                if (!Objects.equals(entry.getKey(), peer.getKey()) || !sameValue(entry.getValue(), peer.getValue(), comparison))
                    return false;
            }
            return true;
        }
        if (left instanceof Object[] a && right instanceof Object[] b) {
            if (a.length != b.length) return false;
            for (int i = 0; i < a.length; i++) if (!sameValue(a[i], b[i], comparison)) return false;
            return true;
        }
        if (left instanceof List<?> a && right instanceof List<?> b) {
            if (a.size() != b.size()) return false;
            var other = b.iterator();
            for (var value : a) if (!sameValue(value, other.next(), comparison)) return false;
            return true;
        }
        if (comparison == Comparison.DELIVERY) return Objects.deepEquals(left, right);
        if (left instanceof Float original && right instanceof Double stored)
            return Double.compare(original.doubleValue(), stored) == 0;
        // Confirm clocks by instant below, then reinsert the retained representation.
        if (comparison == Comparison.CONFIRMED && left instanceof Number) {
            if (left instanceof Byte || left instanceof Short || left instanceof Integer) {
                if (right instanceof Long || right instanceof Integer && !(left instanceof Integer)
                        || right instanceof Short && left instanceof Byte)
                    return ((Number) left).longValue() == ((Number) right).longValue();
            }
            return Objects.deepEquals(left, right);
        }
        if (comparison == Comparison.RESULT_KEY) {
            if (left instanceof Float number) left = number.doubleValue();
            if (right instanceof Float number) right = number.doubleValue();
        }
        if (same(left, right)) return true;
        if (left instanceof java.time.LocalDateTime || right instanceof java.time.LocalDateTime) return false;
        return timestampValue(left) instanceof Instant instant && instant.equals(timestampValue(right));
    }

    private static final class Group {
        long total;
        long exact;
        boolean ambiguous;
        Map<String, Object> sample;
        long sampleCount;
        final java.util.BitSet covered = new java.util.BitSet(0);
    }

    private enum Overlap { NONE, PARTIAL, FULL }

    private Overlap readbackOverlap(Map<String, Object> variant, Group current) throws Throwable {
        var comparison = new Group();
        query(variant, raw -> {
            if (!raw.keySet().containsAll(fields)) throw refused("incomplete target image");
            if (fields.stream().anyMatch(field -> variant.get(field) == null && raw.get(field) != null)) return;
            comparison.total++;
            if (fields.stream().allMatch(field -> sameDelivery(current.sample.get(field), raw.get(field))))
                comparison.exact++;
        });
        if (comparison.exact == 0) return Overlap.NONE;
        return comparison.total == current.total && comparison.exact == current.sampleCount
                ? Overlap.FULL : Overlap.PARTIAL;
    }

    private void query(Map<String, Object> encoded, Consumer<Map<String, Object>> accept) throws Throwable {
        var match = DataMap.create();
        var predicate = keys.isEmpty() ? fields : keys;
        for (String field : predicate) {
            Object value = encoded.get(field);
            if (value != null) match.put(field, value);
            else if (!keys.isEmpty()) throw refused("null target key");
        }
        var filter = TapAdvanceFilter.create().match(match).batchSize(64);
        connector.requireActive();
        connector.functions().getQueryByAdvanceFilterFunction().query(connector.context(), filter, active, result -> {
            if (result.getError() != null) throw refused("incomplete target lookup");
            for (var raw : result.getResults()) accept.accept(raw);
        });
        connector.requireActive();
        if (!connector.isAlive()) throw refused("target lookup interrupted");
    }

    private Group read(Map<String, Object> projection, Map<String, Object> encoded,
            Peers peers, boolean verify) throws Throwable {
        return read(projection, encoded, peers, verify, new Group());
    }

    private Group read(Map<String, Object> projection, Map<String, Object> encoded,
            Peers peers, boolean verify, Group group) throws Throwable {
        var predicate = keys.isEmpty() ? fields : keys;
        boolean counted = keys.isEmpty() && peers instanceof CountedPeers;
        query(encoded, raw -> {
            if (!raw.keySet().containsAll(fields)) throw refused("incomplete target image");
            var stored = new LinkedHashMap<String, Object>();
            boolean structuresMatch = true;
            for (String field : fields) {
                var value = raw.get(field);
                var expected = projection.get(field);
                if (expected instanceof ConvertedValue || expected instanceof Map<?, ?> || expected instanceof List<?>
                        || expected instanceof Object[] || (counted || keys.contains(field)) && expected instanceof Number
                        || keys.isEmpty() && (value instanceof Map<?, ?> || value instanceof List<?> || value instanceof Object[])) {
                    // Decoding without the source schema can collapse a native identifier and
                    // its text. Compare the actual driver values before retaining a preimage.
                    var comparison = counted || keys.contains(field) ? Comparison.RESULT_KEY : Comparison.READBACK;
                    boolean matches = !keys.isEmpty() || counted
                            ? sameValue(encoded.get(field), value, comparison) : same(encoded.get(field), value);
                    if (matches || expected instanceof ConvertedValue carrier && matchesCarrier(field, carrier, value)) {
                        stored.put(field, expected);
                        continue;
                    }
                    // An unmatched native key must not get a second chance as decoded text.
                    if (keys.contains(field)) throw refused("target key equivalence conflict");
                    structuresMatch = false;
                    if (keys.isEmpty() && value != null) {
                        stored.put(field, peerValue(field, value, expected, encoded.get(field)));
                        continue;
                    }
                }
                if (expected instanceof Instant) {
                    // The lookup already applied the destination offset. Interpret its
                    // local carrier through the PDK without applying a second zone.
                    value = timestampValue(value);
                } else if (value != null && (expected instanceof Bytes
                        || expected instanceof Map<?, ?> || expected instanceof List<?>)) {
                    var decoded = TapEventCodec.row(Map.of(field, value), connector.conversions(), PdkRowSchema.EMPTY);
                    value = ConvertedValue.unwrap(decoded.get(field));
                }
                stored.put(field, value);
            }
            if (predicate.stream().anyMatch(field -> projection.get(field) == null && stored.get(field) != null))
                return;
            group.total++;
            if (structuresMatch && fields.stream().allMatch(field -> same(stored.get(field), projection.get(field)))) {
                group.exact++;
                if (group.ambiguous) {
                    if (group.sample == null) group.sample = new LinkedHashMap<>(raw);
                    if (fields.stream().allMatch(field -> sameDelivery(group.sample.get(field), raw.get(field))))
                        group.sampleCount++;
                }
            } else if (keys.isEmpty()) {
                // The filter can also return a containing array. An equal field must
                // never borrow the requested row's representation for that other row.
                // Reserve exact native occurrences before spending any narrower representation
                // that could have widened to the same value on readback.
                if (counted && peers.recordConfirmed(candidate -> matchesNative(candidate, raw, Comparison.DELIVERY), verify)) return;
                if (peers.recordConfirmed(candidate -> matchesNative(candidate, raw, Comparison.CONFIRMED), verify)) return;
                if (!matchesNative(stored, raw, Comparison.DELIVERY)) throw refused("unconfirmed target peer image");
                peers.record(stored, verify);
            } else if (keys.stream().anyMatch(field -> !same(stored.get(field), projection.get(field)))) {
                throw refused("target key equivalence conflict");
            }
        });
        return group;
    }

    private boolean matchesCarrier(String field, ConvertedValue expected, Object stored) {
        if (payload(expected) instanceof Instant instant) return instant.equals(timestampValue(stored));
        // Binary equality includes the subtype. Never collapse native identifiers into plain text.
        if (stored == null || !(expected.value() instanceof Bytes bytes)) return false;
        var decoded = TapEventCodec.row(Map.of(field, stored), connector.conversions(), PdkRowSchema.EMPTY);
        return bytes.equals(ConvertedValue.unwrap(decoded.get(field)));
    }

    private boolean matchesNative(Map<String, Object> candidate, Map<String, Object> raw, Comparison mode) {
        if (!candidate.keySet().containsAll(fields)) return false;
        var encoded = targetRow(candidate);
        return fields.stream().allMatch(field -> sameValue(encoded.get(field), raw.get(field), mode));
    }

    // A lookup can also match a containing array. Keep its own shape and nested
    // carriers. The full native row must still round-trip before any deletion.
    private Object peerValue(String field, Object raw, Object projected, Object encoded) {
        var origins = new LinkedHashMap<Class<?>, String>();
        collectOrigins(projected, encoded, origins);
        var decoded = connector.conversions().read(Map.of(field, raw), PdkRowSchema.EMPTY,
                (value, path) -> origins.get(value.getClass()), TapEventCodec::portable).orElseThrow().get(field);
        return decoded instanceof ConvertedValue carrier ? carrier.value() : decoded;
    }

    // Use only unambiguous origin names observed on this field under this target codec.
    private static void collectOrigins(Object projected, Object encoded, Map<Class<?>, String> origins) {
        if (projected instanceof ConvertedValue carrier) {
            projected = carrier.value();
            if (encoded != null && carrier.originType() != null
                    && !(projected instanceof Map<?, ?>) && !(projected instanceof List<?>)) {
                var type = encoded.getClass();
                if (!origins.containsKey(type)) origins.put(type, carrier.originType());
                else if (!carrier.originType().equals(origins.get(type))) origins.put(type, null);
            }
        }
        if (projected instanceof List<?> values && encoded instanceof List<?> nativeValues
                && values.size() == nativeValues.size()) {
            for (int i = 0; i < values.size(); i++) collectOrigins(values.get(i), nativeValues.get(i), origins);
        } else if (projected instanceof Map<?, ?> values && encoded instanceof Map<?, ?> nativeValues) {
            values.forEach((key, value) -> collectOrigins(value, nativeValues.get(key), origins));
        }
    }

    /** SQL can unwrap binary values. Each destination must encode the same
     * portable binary leaves with its own codecs, including in append history. */
    public static Map<String, Object> withBinaryCarriers(Map<String, Object> projection) {
        var values = new LinkedHashMap<String, Object>();
        projection.forEach((field, value) -> values.put(field, carryBinary(value, false)));
        return values;
    }

    // Inspect the scalar without changing the carried image or its children.
    private static Object payload(Object value) {
        while (value instanceof ConvertedValue carrier) value = carrier.value();
        return value;
    }

    /** Group by the logical number or clock. The full carrier stays in the delivery image. */
    public static Object contributionValue(Object value) {
        if (!(value instanceof ConvertedValue)) return value;
        var raw = payload(value);
        if (raw instanceof Number number) {
            return number instanceof BigDecimal decimal ? decimal.stripTrailingZeros() : number;
        }
        if (raw instanceof Instant || raw instanceof java.time.LocalDateTime || raw instanceof java.time.LocalDate
                || raw instanceof java.time.LocalTime || raw instanceof java.time.OffsetTime) return raw;
        return value;
    }

    // A nested binary can borrow its source type from an unrelated field.
    // Its bytes and subtype are sufficient. Scalar projections already use Bytes.
    public static Object countedValue(Object value) {
        return value instanceof Map<?, ?> || value instanceof List<?> ? carryBinary(value, true) : value;
    }

    private static Object carryBinary(Object value, boolean counted) {
        return switch (value) {
            case Bytes bytes -> new ConvertedValue(bytes, null, "TapBinaryValue", null, null);
            case ConvertedValue c -> {
                if (!counted) yield c;
                if (c.value() instanceof Bytes bytes) yield carryBinary(bytes, true);
                // Preserve origins needed to restore other native types, including nested identifiers.
                var inner = countedValue(c.value());
                yield inner == c.value() ? c : new ConvertedValue(inner, c.originType(), c.valueKind(),
                        c.typeDescription(), c.temporalDescription());
            }
            case Map<?, ?> map -> PdkContainerValues.map(map, (key, index, child) -> carryBinary(child, counted));
            case List<?> list -> PdkContainerValues.collection(list, (key, index, child) -> carryBinary(child, counted));
            case null, default -> value;
        };
    }

    private Map<String, Object> targetRow(Map<String, Object> row) {
        var values = withBinaryCarriers(row);
        values.replaceAll((field, value) -> value instanceof Instant instant
                ? new TapDateTimeValue(new DateTime(instant)) : value);
        var encoded = TapEventCodec.mutable(values, connector.conversions(), active.getNameFieldMap());
        // Check the actual destination codec before even looking up the affected group.
        row.forEach((field, value) -> checkTimestamps(field, value, encoded.get(field)));
        return encoded;
    }

    private void checkTimestamps(String field, Object value, Object encoded) {
        value = payload(value);
        if (value instanceof Map<?, ?> map) {
            map.forEach((key, child) -> checkTimestamps(field, child,
                    encoded instanceof Map<?, ?> target ? target.get(key) : null));
        } else if (value instanceof Object[] array) {
            checkTimestampElements(field, java.util.Arrays.asList(array), encoded);
        } else if (value instanceof List<?> list) {
            checkTimestampElements(field, list, encoded);
        } else if (value instanceof Instant expected && !expected.equals(timestampValue(encoded))) {
            throw refused("Join target loses timestamp precision for " + field);
        }
    }

    private void checkTimestampElements(String field, List<?> values, Object encoded) {
        if (encoded instanceof Object[] array) encoded = java.util.Arrays.asList(array);
        // Without positional correspondence, a timestamp anywhere in this sequence is unproven.
        var target = encoded instanceof List<?> list && list.size() == values.size() ? list : null;
        for (int i = 0; i < values.size(); i++)
            checkTimestamps(field, values.get(i), target == null ? null : target.get(i));
    }

    private static Object timestampValue(Object value) {
        if (value instanceof java.time.LocalDateTime local) return new DateTime(local).toInstant();
        if (value instanceof java.time.OffsetDateTime offset) return offset.toInstant();
        if (value instanceof java.time.ZonedDateTime zoned) return zoned.toInstant();
        if (value instanceof java.util.Date date
                && (date.getClass() == java.util.Date.class || date instanceof java.sql.Timestamp))
            return date.toInstant();
        return value;
    }

    private static boolean nonFinite(Number number) {
        return number instanceof Double d && !Double.isFinite(d) || number instanceof Float f && !Float.isFinite(f);
    }

    private static boolean same(Object left, Object right) {
        if (left instanceof Number a && right instanceof Number b) {
            boolean specialA = nonFinite(a);
            boolean specialB = nonFinite(b);
            if (specialA || specialB)
                return specialA && specialB && Double.compare(a.doubleValue(), b.doubleValue()) == 0;
            return new BigDecimal(a.toString()).compareTo(new BigDecimal(b.toString())) == 0;
        }
        return Objects.deepEquals(left, right);
    }

    private void insert(Map<String, Object> row, long count) throws Throwable {
        for (long i = 0; i < count; i++) {
            write(TapInsertRecordEvent.create().table(tableId).after(targetRow(row)));
        }
    }

    private void write(TapRecordEvent event) throws Throwable {
        connector.requireActive();
        boolean[] acknowledged = {false};
        connector.functions().getWriteRecordFunction().writeRecord(connector.context(),
                new ArrayList<>(List.of(event)), active, result -> {
                    if (result.getErrorMap() != null && !result.getErrorMap().isEmpty()) throw refused("target write failed");
                    acknowledged[0] = true;
                });
        if (!acknowledged[0]) throw refused("missing target write receipt");
    }

    private long addCount(long total, long count) {
        if (Long.MAX_VALUE - total < count) throw refused("Join result count overflow");
        return total + count;
    }

    private TapstateException refused(String detail) {
        return new TapstateException(ConnectorError.TARGET_IDENTITY_CHECK_FAILED,
                Map.of("connector", connector.connectorId(), "table", tableId, "detail", detail), null);
    }

    @Override public synchronized void close() {
        stopped = true;
        close.run();
    }
}
