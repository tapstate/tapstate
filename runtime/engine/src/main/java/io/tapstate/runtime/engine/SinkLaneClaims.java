package io.tapstate.runtime.engine;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.spi.sink.TargetKeyConstraints;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** All values a row releases or acquires in its physical target, under proven simple equality. */
final class SinkLaneClaims implements java.io.Serializable {
    private static final long serialVersionUID = 1L;
    record Key(String table, List<String> columns, List<Object> value) {
        int fingerprint() { return fingerprint(table, columns, value.hashCode()); }

        /** Missing columns cannot rule out a conflict with a prior unique tuple. */
        boolean mayMatch(Map<String, Object> image) {
            if (image == null) return false;
            for (int i = 0; i < columns.size(); i++) {
                String column = columns.get(i);
                if (!image.containsKey(column)) continue;
                Object actual = ConvertedValue.unwrap(image.get(column));
                if (actual instanceof Number number) actual = number.longValue();
                if (!Objects.equals(actual, value.get(i))) return false;
            }
            return true;
        }

        static int fingerprint(String table, List<String> columns, int tupleHash) {
            return 31 * (31 * table.hashCode() + columns.hashCode()) + tupleHash;
        }
    }
    record Row(Envelope event, String table, Set<Key> keys, List<String> fences, String destination,
            boolean reserved, boolean tableOrdered, NestDeleteWrite deletion) {
        Row withDeletion(NestDeleteWrite protectedDelete) {
            return new Row(event, table, keys, fences, destination, reserved, tableOrdered, protectedDelete);
        }
    }

    private final String node;
    private final SinkTarget target;
    private final TargetKeyConstraints constraints;
    private final List<List<String>> secondary;
    private final boolean assembled;

    SinkLaneClaims(String node, String stream, SinkTarget target, TargetKeyConstraints constraints) {
        this(node, stream, target, constraints, false);
    }

    SinkLaneClaims(String node, String stream, SinkTarget target, TargetKeyConstraints constraints, boolean assembled) {
        this.node = node;
        this.target = target;
        this.constraints = constraints;
        this.assembled = assembled;
        var keys = new ArrayList<>(constraints.uniqueKeys());
        if (target.explicitMatchFields()) {
            requireSelectedKey(node, stream, target, constraints);
            keys.removeIf(key -> sameKeyColumns(key, target.keyColumns()));
        } else {
            keys.removeIf(k -> k.equals(target.keyColumns()));
        }
        secondary = List.copyOf(keys);
    }

    boolean routesByKeyOnly(String key) {
        var columns = List.of(key);
        return target.keyColumns().equals(columns) && constraints.uniqueKeys().equals(List.of(columns));
    }

    static Map<String, SinkLaneClaims> prepare(String node, Map<String, SinkTarget> targets,
            Map<String, TargetKeyConstraints> evidence) {
        return prepare(node, targets, evidence, Set.of());
    }

    static Map<String, SinkLaneClaims> prepare(String node, Map<String, SinkTarget> targets,
            Map<String, TargetKeyConstraints> evidence, Set<String> assembledStreams) {
        var uncoordinatedTables = new HashSet<String>();
        targets.values().forEach(target -> {
            if (target.nonUniqueMatchFields() || target.uncoordinatedUniqueMatchFields()) {
                uncoordinatedTables.add(target.table());
            }
        });
        var byStream = new LinkedHashMap<String, SinkLaneClaims>();
        var byTable = new HashMap<String, SinkLaneClaims>();
        targets.forEach((stream, target) -> {
            if (!target.keyed() || target.nonUniqueMatchFields() || target.uncoordinatedUniqueMatchFields()) return;
            if (uncoordinatedTables.contains(target.table())) {
                throw RoutingKeys.unknownTargetOrder(node, stream);
            }
            var claims = new SinkLaneClaims(node, stream, target,
                    evidence.getOrDefault(stream, TargetKeyConstraints.unknown()),
                    assembledStreams.contains(stream));
            var previous = byTable.putIfAbsent(target.table(), claims);
            if (previous != null && (!sharesSelectedKey(previous.target, target) || !claims.samePhysicalProof(previous))) {
                throw RoutingKeys.unknownTargetOrder(node, stream);
            }
            byStream.put(stream, claims);
        });
        return Map.copyOf(byStream);
    }

    static boolean sharesSelectedKey(SinkTarget first, SinkTarget next) {
        return first.explicitMatchFields() && next.explicitMatchFields() && first.keyed()
                && first.keyColumns().equals(next.keyColumns());
    }

    private boolean samePhysicalProof(SinkLaneClaims other) {
        var indexes = Set.copyOf(constraints.uniqueKeys());
        return constraints.exactScalarEquality() && other.constraints.exactScalarEquality()
                && constraints.generatedDocumentIdentity() == other.constraints.generatedDocumentIdentity()
                && indexes.equals(Set.copyOf(other.constraints.uniqueKeys()))
                && indexes.stream().flatMap(List::stream).allMatch(column -> Objects.equals(
                        constraints.fieldTypes().get(column), other.constraints.fieldTypes().get(column)));
    }

    String table() { return target.table(); }

    boolean explicitMatchFields() { return target.explicitMatchFields(); }

    List<List<String>> secondaryKeys() { return secondary; }

    /** Checks the actual output's reservation before dispatch. An update can need a recovery interval. */
    boolean validateAdmission(Envelope row) {
        if (row.op() == Op.READ) {
            // Snapshot rows have no old image and bypass CDC reservations.
            if (target.explicitMatchFields()) {
                for (var index : secondary) {
                    for (var column : index) {
                        Object value = row.after().get(column);
                        if (RoutingKeys.hasUnprovenTargetEquality(value, ConvertedValue.unwrap(value))) throw unsupported(row);
                    }
                }
            }
            return false;
        }
        if (!requiresReservation(row)) return false;
        describe(row, true);
        return row.op() == Op.UPDATE;
    }

    static void requireSelectedKey(String node, String stream, SinkTarget target, TargetKeyConstraints constraints) {
        if (!target.uniqueMatchFields()) {
            throw RoutingKeys.unknownTargetOrder(node, stream);
        }
        List<String> columns = target.keyColumns();
        if (columns.isEmpty() || Set.copyOf(columns).size() != columns.size()
                || !constraints.exactScalarEquality() || !constraints.provesTableWideUniqueness()
                || !columns.stream().allMatch(column -> supportsEquality(constraints.fieldTypes().get(column)))
                || constraints.uniqueKeys().stream().noneMatch(key -> sameKeyColumns(key, columns))) {
            throw RoutingKeys.unknownTargetOrder(node, stream);
        }
    }

    /** Equality on the complete tuple is independent of the physical index's column order. */
    private static boolean sameKeyColumns(List<String> key, List<String> selected) {
        return key.size() == selected.size() && Set.copyOf(key).equals(Set.copyOf(selected));
    }

    boolean requiresReservation(Envelope e) {
        if (!constraints.exactScalarEquality()) {
            // This table cannot admit a move. Rows that stay on their existing key can still use its native writer.
            if (e.op() == Op.UPDATE) {
                for (var column : target.keyColumns()) {
                    Object oldKey = e.before() == null ? null : ConvertedValue.unwrap(e.before().get(column));
                    Object newKey = e.after() == null ? null : ConvertedValue.unwrap(e.after().get(column));
                    if (oldKey == null || !java.util.Objects.deepEquals(oldKey, newKey)) throw unsupported(e);
                }
            }
            return false;
        }
        for (var column : target.keyColumns()) {
            if (e.op() != Op.INSERT && !known(e.before(), column, false)
                    || e.op() != Op.DELETE && !known(e.after(), column, false)) throw unsupported(e);
        }
        if (e.op() == Op.UPDATE && differs(e, target.keyColumns())) return true;
        for (var columns : secondary) {
            if (generated(columns, e)) continue;
            if (e.op() != Op.UPDATE || differs(e, columns)) return true;
            // A partial or non-scalar key cannot prove a secondary value was preserved.
            for (String column : columns) {
                if (!known(e.before(), column, true) || !known(e.after(), column, true)) return true;
            }
        }
        return false;
    }

    private static boolean differs(Envelope row, List<String> columns) {
        if (row.before() == null || row.after() == null) return false;
        for (var col : columns) {
            Object oldValue = ConvertedValue.unwrap(row.before().get(col));
            Object newValue = ConvertedValue.unwrap(row.after().get(col));
            if (!java.util.Objects.deepEquals(oldValue, newValue)) return true;
        }
        return false;
    }

    /** A known row can release an unknown secondary value. Order that release against the whole table. */
    private boolean ordersByTable(Envelope e) {
        if (e.before() == null) return false;
        boolean deleting = e.op() == Op.DELETE;
        // Assembled outputs (such as Nest) carry logical history keys in before, never target-only
        // secondary unique columns. Table-order the move when only secondary old values are omitted.
        boolean allowsAssembledMove = assembled && target.explicitMatchFields();
        if (!deleting && (e.op() != Op.UPDATE || (!allowsAssembledMove && differs(e, target.keyColumns())))) return false;
        // describe always claims the complete primary key, even when a secondary tuple is absent.
        boolean omitted = false;
        for (var columns : secondary) {
            if (generated(columns, e)) continue;
            for (var column : columns) {
                if (!deleting && !known(e.after(), column, true)) return false;
                if (!e.before().containsKey(column) && !column.equals("_id")) omitted = true;
                else if (!known(e.before(), column, true)) return false;
            }
        }
        return omitted;
    }

    /** An UPDATE that preserves a unique value can still acquire it through an ordinary upsert. */
    void rememberOrdinary(Envelope row, PriorSinkWrites prior) {
        if (!constraints.exactScalarEquality() || row.op() != Op.UPDATE) return;
        PriorSinkWrites.Prefix prefix = null;
        for (var columns : secondary) {
            if (generated(columns, row)) continue;
            if (prefix == null) {
                prefix = prior.append(RoutingKeys.writerLane(node, target, row, row.after()));
                prefix.add(table().hashCode());
            }
            int tupleHash = 1;
            for (var column : columns) {
                Object value = ConvertedValue.unwrap(row.after().get(column));
                int hash = value instanceof Number number ? Long.hashCode(number.longValue()) : Objects.hashCode(value);
                tupleHash = 31 * tupleHash + hash;
            }
            prefix.add(Key.fingerprint(table(), columns, tupleHash));
        }
    }

    Row describe(Envelope e, boolean reserved) {
        boolean tableOrdered = reserved && ordersByTable(e);
        var keys = new HashSet<Key>();
        var fences = new LinkedHashSet<String>();
        var last = e.op() == Op.DELETE ? e.before() : e.after();
        for (var image : images(e)) {
            claim(keys, target.keyColumns(), image, e, false);
            fences.add(RoutingKeys.writerLane(node, target, e, image));
            for (var columns : secondary) {
                if (generated(columns, e)) continue;
                if (tableOrdered && image == e.before()
                        && columns.stream().anyMatch(column -> !image.containsKey(column))) continue;
                claim(keys, columns, image, e, true);
            }
        }
        if (e.op() == Op.UPDATE && (hasId(e.before()) || hasId(e.after()))
                && !Objects.equals(documentId(e.before()), documentId(e.after()))) throw unsupported(e);
        return new Row(e, table(), keys, List.copyOf(fences), RoutingKeys.writerLane(node, target, e, last),
                reserved, tableOrdered, null);
    }

    private Collection<Map<String, Object>> images(Envelope e) {
        return switch (e.op()) {
            case UPDATE -> {
                if (e.before() == null || e.after() == null) throw unsupported(e);
                yield List.of(e.before(), e.after());
            }
            case INSERT -> List.of(e.after());
            case DELETE -> List.of(e.before());
            default -> throw new IllegalArgumentException("expected a row mutation");
        };
    }

    private void claim(Set<Key> keys, List<String> columns, Map<String, Object> image, Envelope e, boolean allowExplicitNull) {
        var tuple = new ArrayList<>();
        for (var column : columns) {
            if (!known(image, column, allowExplicitNull)) throw unsupported(e);
            Object value = ConvertedValue.unwrap(image.get(column));
            tuple.add(value instanceof Number n ? n.longValue() : value);
        }
        keys.add(new Key(target.table(), columns, Collections.unmodifiableList(tuple)));
    }

    private boolean known(Map<String, Object> image, String column, boolean allowExplicitNull) {
        if (image == null) return false;
        Object value = image.get(column);
        Object v = ConvertedValue.unwrap(value);
        if (target.explicitMatchFields() && RoutingKeys.hasUnprovenTargetEquality(value, v)) return false;
        var type = constraints.fieldTypes().get(column);
        // An explicit null occupies a unique index entry. An omitted column has no known value.
        if (v == null) return allowExplicitNull && !column.equals("_id") && image.containsKey(column)
                && supportsEquality(type);
        return type == TapstateType.STRING && v instanceof String || type == TapstateType.INT64
                && (v instanceof Long || v instanceof Integer || v instanceof Short || v instanceof Byte);
    }

    private static boolean supportsEquality(TapstateType type) {
        return type == TapstateType.STRING || type == TapstateType.INT64;
    }

    // The physical integer width does not change identity. Keep native identifiers distinct from text.
    private static Object documentId(Map<String, Object> image) {
        Object value = image.get("_id");
        return value instanceof ConvertedValue carrier && "Int32".equals(carrier.valueKind())
                ? carrier.value() : value;
    }

    private static boolean hasId(Map<String, Object> image) {
        return image != null && image.containsKey("_id");
    }

    private boolean generated(List<String> columns, Envelope e) {
        return constraints.generatedDocumentIdentity() && columns.equals(List.of("_id"))
                && !hasId(e.before()) && !hasId(e.after());
    }

    private TapstateException unsupported(Envelope row) {
        return RoutingKeys.unknownTargetOrder(node, row.src());
    }
}
