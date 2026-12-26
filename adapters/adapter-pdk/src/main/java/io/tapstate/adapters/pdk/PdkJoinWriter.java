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
    private final TapTable table;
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
        this.table = table;
        this.fields = List.copyOf(fields);
        this.keys = List.copyOf(keys);
        this.close = close;
        table.setLogicPrimaries(keys.isEmpty() ? fields : keys);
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
        connector.functions().getQueryByAdvanceFilterFunction().query(connector.context(), filter, table, result -> {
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
    }

    public record Peer(String identity, Map<String, Object> image, long count) {}

    /** The dispatch fence is checked inside the serialized interval, including on replay. */
    public void reconcile(Map<String, Object> projection, long desired, Peers peers, Runnable fence) {
        reconcile(projection, desired, peers, fence, null);
    }

    public synchronized void reconcile(Map<String, Object> projection, long desired, Peers peers, Runnable fence,
            Map<String, Object> previous) {
        try {
            if (stopped || desired < 0 || !keys.isEmpty() && desired > 1 || !projection.keySet().containsAll(fields))
                throw refused("invalid Join dispatch");
            connector.underLoader(() -> {
                fence.run();
                var encoded = targetRow(projection);
                long required = Math.addExact(desired, variants(encoded, peers, false));
                var current = read(projection, encoded, peers, false);
                if (keys.isEmpty() && current.total != current.exact) peers.validate();
                if (!keys.isEmpty() && current.total > 1)
                    throw refused("another row occupies the selected key");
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
                        write(TapDeleteRecordEvent.create().table(table.getId()).before(
                                targetRow(previous == null ? projection : previous)));
                    }
                    for (var peer = peers.next(null); peer != null; peer = peers.next(peer.identity()))
                        insert(peer.image(), peer.count());
                    if (required != desired) variants(encoded, peers, true);
                    insert(projection, desired);
                    fence.run();
                    connector.requireActive();
                    functions.getTransactionCommitFunction().commit(connector.context());
                } catch (Throwable failure) {
                    try { functions.getTransactionRollbackFunction().rollback(connector.context()); }
                    catch (Throwable rollback) { failure.addSuppressed(rollback); }
                    throw failure;
                }
                var after = read(projection, encoded, peers, true);
                if (after.exact != required || peers.next(null) != null) throw refused("unconfirmed Join result");
                return null;
            });
        } catch (Throwable failure) {
            throw report(failure);
        }
    }

    // A custom reverse codec can map equivalent logical keys to different native identifiers.
    // Only compare their converted forms here. No target lookup or write is permitted.
    public synchronized void requireSameKey(Map<String, Object> prior, Map<String, Object> next) {
        if (keys.stream().allMatch(key -> sameDelivery(prior.get(key), next.get(key)))) return;
        try {
            connector.underLoader(() -> {
                var previous = targetRow(prior);
                var replacement = targetRow(next);
                for (var key : keys) {
                    if (previous.get(key) == null || !sameLogicalValue(previous.get(key), replacement.get(key)))
                        throw refused("target key equivalence conflict");
                }
                return null;
            });
        } catch (Throwable failure) {
            throw report(failure);
        }
    }

    private TapstateException report(Throwable failure) {
        stopped = true;
        var reported = failure instanceof TapstateException coded ? coded : PdkSinkWriter.writeFailed(connector.connectorId(), failure);
        if (failureObserver != null && reported.code() instanceof ConnectorError)
            failureObserver.accept(connector.failureFact(reported));
        return reported;
    }

    // A target may expose all integers as Long or all offsets as one instant. Rebuild
    // the group from its frozen contributions, never by guessing types from readback.
    private long variants(Map<String, Object> encoded, Peers peers, boolean write) throws Throwable {
        if (!keys.isEmpty() || !(peers instanceof CountedPeers counted)) return 0;
        long count = 0;
        for (var variant = counted.variant(null); variant != null; variant = counted.variant(variant.identity())) {
            var nativeRow = targetRow(variant.image());
            if (!fields.stream().allMatch(field -> sameLogicalValue(encoded.get(field), nativeRow.get(field)))) continue;
            count = Math.addExact(count, variant.count());
            if (write) insert(variant.image(), variant.count());
        }
        return count;
    }

    private static boolean sameLogicalValue(Object left, Object right) {
        return sameValue(left, right, false);
    }

    // A reverse codec can observe both the field order and the carrier around a document.
    private static boolean sameDelivery(Object left, Object right) {
        return sameValue(left, right, true);
    }

    private static boolean sameValue(Object left, Object right, boolean delivery) {
        if (left == right) return true;
        if (delivery && left instanceof ConvertedValue a && right instanceof ConvertedValue b) {
            return Objects.equals(a.originType(), b.originType()) && Objects.equals(a.valueKind(), b.valueKind())
                    && Objects.equals(a.typeDescription(), b.typeDescription())
                    && Objects.equals(a.temporalDescription(), b.temporalDescription())
                    && sameDelivery(a.value(), b.value());
        }
        if (left instanceof Map<?, ?> a && right instanceof Map<?, ?> b) {
            if (!delivery) return a.keySet().equals(b.keySet())
                    && a.entrySet().stream().allMatch(e -> sameLogicalValue(e.getValue(), b.get(e.getKey())));
            if (a.size() != b.size()) return false;
            var other = b.entrySet().iterator();
            for (var entry : a.entrySet()) {
                var peer = other.next();
                if (!Objects.equals(entry.getKey(), peer.getKey()) || !sameDelivery(entry.getValue(), peer.getValue()))
                    return false;
            }
            return true;
        }
        if (left instanceof Object[] a && right instanceof Object[] b) {
            if (a.length != b.length) return false;
            for (int i = 0; i < a.length; i++) if (!sameValue(a[i], b[i], delivery)) return false;
            return true;
        }
        if (left instanceof List<?> a && right instanceof List<?> b) {
            if (a.size() != b.size()) return false;
            var other = b.iterator();
            for (var value : a) if (!sameValue(value, other.next(), delivery)) return false;
            return true;
        }
        if (delivery) return Objects.deepEquals(left, right);
        if (same(left, right)) return true;
        if (left instanceof java.time.LocalDateTime || right instanceof java.time.LocalDateTime) return false;
        return timestampValue(left) instanceof Instant instant && instant.equals(timestampValue(right));
    }

    private static final class Group {
        long total;
        long exact;
    }

    private Group read(Map<String, Object> projection, Map<String, Object> encoded,
            Peers peers, boolean verify) throws Throwable {
        var match = DataMap.create();
        var predicate = keys.isEmpty() ? fields : keys;
        for (String field : predicate) {
            Object value = encoded.get(field);
            if (value != null) match.put(field, value);
            else if (!keys.isEmpty()) throw refused("null target key");
        }
        var group = new Group();
        var filter = TapAdvanceFilter.create().match(match).batchSize(64);
        connector.requireActive();
        connector.functions().getQueryByAdvanceFilterFunction().query(connector.context(), filter, table, result -> {
            if (result.getError() != null) throw refused("incomplete target lookup");
            for (var raw : result.getResults()) {
                if (!raw.keySet().containsAll(fields)) throw refused("incomplete target image");
                var stored = new LinkedHashMap<String, Object>();
                boolean structuresMatch = true;
                for (String field : fields) {
                    var value = raw.get(field);
                    var expected = projection.get(field);
                    if (expected instanceof ConvertedValue || expected instanceof Map<?, ?> || expected instanceof List<?>
                            || expected instanceof Object[] || keys.isEmpty()
                            && (value instanceof Map<?, ?> || value instanceof List<?> || value instanceof Object[])) {
                        // Decoding without the source schema can collapse a native identifier and
                        // its text. Compare the actual driver values before retaining a preimage.
                        boolean matches = !keys.isEmpty() || peers instanceof CountedPeers
                                ? sameLogicalValue(encoded.get(field), value) : same(encoded.get(field), value);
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
                    continue;
                group.total++;
                if (structuresMatch && fields.stream().allMatch(field -> same(stored.get(field), projection.get(field)))) {
                    group.exact++;
                } else if (keys.isEmpty()) {
                    // The filter can also return a containing array. An equal field must
                    // never borrow the requested row's representation for that other row.
                    if (peers.recordConfirmed(candidate -> matchesNative(candidate, raw), verify)) continue;
                    if (!matchesNative(stored, raw)) throw refused("unconfirmed target peer image");
                    peers.record(stored, verify);
                } else if (keys.stream().anyMatch(field -> !same(stored.get(field), projection.get(field)))) {
                    throw refused("target key equivalence conflict");
                }
            }
        });
        connector.requireActive();
        if (!connector.isAlive()) throw refused("target lookup interrupted");
        return group;
    }

    private boolean matchesCarrier(String field, ConvertedValue expected, Object stored) {
        if (expected.value() instanceof Instant instant) return instant.equals(timestampValue(stored));
        // Binary equality includes the subtype. Never collapse native identifiers into plain text.
        if (stored == null || !(expected.value() instanceof Bytes bytes)) return false;
        var decoded = TapEventCodec.row(Map.of(field, stored), connector.conversions(), PdkRowSchema.EMPTY);
        return bytes.equals(ConvertedValue.unwrap(decoded.get(field)));
    }

    private boolean matchesNative(Map<String, Object> candidate, Map<String, Object> raw) {
        if (!candidate.keySet().containsAll(fields)) return false;
        var encoded = targetRow(candidate);
        return fields.stream().allMatch(field -> sameDelivery(encoded.get(field), raw.get(field)));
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

    /** Reproduce the scalar identity used before source widths and zones were retained for delivery. */
    public static Object contributionValue(Object value) {
        if (!(value instanceof ConvertedValue carrier)) return value;
        if (ConvertedValue.unwrap(carrier) instanceof Number number) {
            return number instanceof BigDecimal decimal ? decimal.stripTrailingZeros() : number;
        }
        return switch (carrier.valueKind()) {
            case "ZonedDateTime", "OffsetDateTime", "RawZonedDateTime", "RawOffsetDateTime",
                    "LocalDateTime", "LocalDate", "LocalTime", "OffsetTime" -> {
                var description = carrier.typeDescription();
                var descriptor = description != null && description.startsWith("[")
                        ? (String) ((List<?>) io.tapstate.core.common.JsonReader.parseUnique(description)).getLast() : null;
                yield new ConvertedValue(carrier.value(), carrier.originType(), "TapRawValue", descriptor, null);
            }
            case null, default -> carrier;
        };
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
        var encoded = TapEventCodec.mutable(values, connector.conversions(), table.getNameFieldMap());
        // Check the actual destination codec before even looking up the affected group.
        row.forEach((field, value) -> checkTimestamps(field, value, encoded.get(field)));
        return encoded;
    }

    private void checkTimestamps(String field, Object value, Object encoded) {
        if (value instanceof ConvertedValue carrier) value = carrier.value();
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
            write(TapInsertRecordEvent.create().table(table.getId()).after(targetRow(row)));
        }
    }

    private void write(TapRecordEvent event) throws Throwable {
        connector.requireActive();
        boolean[] acknowledged = {false};
        connector.functions().getWriteRecordFunction().writeRecord(connector.context(),
                new ArrayList<>(List.of(event)), table, result -> {
                    if (result.getErrorMap() != null && !result.getErrorMap().isEmpty()) throw refused("target write failed");
                    acknowledged[0] = true;
                });
        if (!acknowledged[0]) throw refused("missing target write receipt");
    }

    private TapstateException refused(String detail) {
        return new TapstateException(ConnectorError.TARGET_IDENTITY_CHECK_FAILED,
                Map.of("connector", connector.connectorId(), "table", table.getId(), "detail", detail), null);
    }

    @Override public synchronized void close() {
        stopped = true;
        close.run();
    }
}
