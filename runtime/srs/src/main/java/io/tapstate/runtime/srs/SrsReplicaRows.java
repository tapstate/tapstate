package io.tapstate.runtime.srs;

import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.RowDelta;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsReplicaId;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Builds target envelopes only from explicit row-image and selected-key evidence. */
public final class SrsReplicaRows {
    public enum Image { COMPLETE, ASSIGNMENTS, UNKNOWN }
    public enum KeyChange { UNCHANGED, CHANGED, UNKNOWN }
    public enum Reason {
        UPDATE_KEY_UNPROVEN, UPDATE_OLD_KEY_MISSING, DELETE_KEY_MISSING,
        INSERT_AFTER_INCOMPLETE, UPDATE_AFTER_INCOMPLETE, DELTA_SEMANTICS_UNPROVEN,
        PREDECESSOR_UNAVAILABLE, KEYLESS_BEFORE_INCOMPLETE, KEYLESS_AFTER_INCOMPLETE,
        VALUE_UNSUPPORTED, FIELD_COLLISION, EVENT_UNSUPPORTED
    }

    /** The row must be the confirmed immediate predecessor in this replica generation. */
    public record Predecessor(long generation, long sequence, Map<String, Object> row) {
        public Predecessor {
            if (generation < 1 || sequence < -1) throw new IllegalArgumentException("invalid replica predecessor");
            row = immutable(Objects.requireNonNull(row, "row"));
        }
    }

    /** Evidence is supplied by the selected capture mode and the bound replica replay cursor. */
    public record Evidence(long generation, long sequence, Image before, Image after,
            KeyChange keyChange, Predecessor predecessor) {
        public Evidence {
            if (generation < 1 || sequence < 0) throw new IllegalArgumentException("invalid replica event position");
            Objects.requireNonNull(before, "before");
            Objects.requireNonNull(after, "after");
            Objects.requireNonNull(keyChange, "keyChange");
        }

        public static Evidence complete(long generation, long sequence) {
            return new Evidence(generation, sequence, Image.COMPLETE, Image.COMPLETE, KeyChange.UNKNOWN, null);
        }
    }

    private static final Map<Reason, IoError> IMAGE_FAILURE_CODES = Map.of(
            Reason.UPDATE_KEY_UNPROVEN, IoError.SRS_REPLICA_UPDATE_KEY_UNPROVEN,
            Reason.UPDATE_OLD_KEY_MISSING, IoError.SRS_REPLICA_UPDATE_OLD_KEY_MISSING,
            Reason.DELETE_KEY_MISSING, IoError.SRS_REPLICA_DELETE_KEY_MISSING,
            Reason.INSERT_AFTER_INCOMPLETE, IoError.SRS_REPLICA_INSERT_AFTER_INCOMPLETE,
            Reason.UPDATE_AFTER_INCOMPLETE, IoError.SRS_REPLICA_UPDATE_AFTER_INCOMPLETE,
            Reason.DELTA_SEMANTICS_UNPROVEN, IoError.SRS_REPLICA_DELTA_SEMANTICS_UNPROVEN,
            Reason.PREDECESSOR_UNAVAILABLE, IoError.SRS_REPLICA_PREDECESSOR_UNAVAILABLE);

    public static boolean isImageFailure(TapstateErrorCode code) {
        return code == IoError.SRS_REPLICA_EVENT_UNPROVEN || IMAGE_FAILURE_CODES.containsValue(code);
    }

    /** Snapshot and replay use the same diagnostic for the same projection failure. */
    public static final class Failure extends RuntimeException {
        private final Reason reason;
        private final List<String> fields;

        private Failure(Reason reason, List<String> fields, Throwable cause) {
            super(reason.name(), cause);
            this.reason = reason;
            this.fields = List.copyOf(fields);
        }

        public Reason reason() { return reason; }
        public List<String> fields() { return fields; }

        public TapstateException diagnostic(SrsReplicaId id, long sequence) {
            var code = IMAGE_FAILURE_CODES.getOrDefault(reason, IoError.SRS_REPLICA_EVENT_UNPROVEN);
            boolean generic = code == IoError.SRS_REPLICA_EVENT_UNPROVEN;
            return new TapstateException(code, Map.of("source", id.sourceId(), "table", id.table(),
                    "sequence", sequence, generic ? "reason" : "fields",
                    generic ? reason.name() : String.join(", ", fields)), this);
        }
    }

    private final String target;
    private final List<String> keyFields;
    private final List<String> sourceKey;
    private final String identityField;
    private final String preservedField;
    private final boolean directIdentity;

    /** Empty key fields select a full-row digest; selected fields retain their declared order. */
    public SrsReplicaRows(String target, List<String> keyFields, String identityField, String preservedField) {
        this(target, keyFields, identityField, preservedField, List.of());
    }

    /** Source primary keys attest ownership independently of the selected replica identity. */
    public SrsReplicaRows(String target, List<String> keyFields, String identityField, String preservedField,
            List<String> sourceKey) {
        this.sourceKey = List.copyOf(sourceKey);
        if (target == null || target.isBlank() || identityField == null || identityField.isBlank()
                || preservedField == null || preservedField.isBlank() || identityField.equals(preservedField)) {
            throw new IllegalArgumentException("replica projection requires distinct identity and preserved fields");
        }
        this.target = target;
        this.keyFields = List.copyOf(keyFields);
        if (this.keyFields.stream().anyMatch(field -> field == null || field.isBlank())
                || new LinkedHashSet<>(this.keyFields).size() != this.keyFields.size()) {
            throw new IllegalArgumentException("invalid replica key fields");
        }
        this.identityField = identityField;
        this.preservedField = preservedField;
        directIdentity = this.keyFields.equals(List.of(identityField));
    }

    public List<String> keyFields() { return keyFields; }
    List<String> sourceKey() { return sourceKey; }
    public String identityField() { return identityField; }

    /** Uses the same store-local field escape for rows, indexes and lookup predicates. */
    public String lookupField(String logical) {
        if (!directIdentity && logical.equals(identityField)) return preservedField;
        if (!directIdentity && logical.startsWith(identityField + ".")) {
            return preservedField + logical.substring(identityField.length());
        }
        return logical;
    }

    /** A successful full-table scan supplies complete rows by its capture contract. */
    public Envelope snapshot(Envelope event) {
        if (event.op() != Op.READ || event.after() == null) throw failure(Reason.INSERT_AFTER_INCOMPLETE);
        return upsert(event, event.after(), identity(event.after(), Reason.INSERT_AFTER_INCOMPLETE), Set.of());
    }

    /** The returned order is the order in which the target must confirm the operations. */
    public List<Envelope> replay(Envelope event, Evidence evidence) {
        Objects.requireNonNull(event, "event");
        Objects.requireNonNull(evidence, "evidence");
        if (!event.removed().isEmpty()) throw failure(Reason.DELTA_SEMANTICS_UNPROVEN);
        return switch (event.op()) {
            case INSERT -> List.of(insert(event, evidence));
            case DELETE -> List.of(delete(event, evidence));
            case UPDATE -> update(event, evidence);
            case READ, DDL -> throw failure(Reason.EVENT_UNSUPPORTED);
        };
    }

    /** Hides the physical identity and reverses only the assessed store-local field escape. */
    public Map<String, Object> restore(Map<String, Object> stored) {
        Objects.requireNonNull(stored, "stored");
        if (directIdentity) return immutable(stored);
        Map<String, Object> row = new LinkedHashMap<>(stored);
        row.remove(identityField);
        if (row.containsKey(preservedField)) row.put(identityField, row.remove(preservedField));
        return immutable(row);
    }

    public boolean acceptsDelta(RowDelta delta) {
        return delta != null && !delta.completeImages() && directIdentity && identityField.equals(delta.stableKey());
    }

    /** The checked predecessor exists at this sequence. The sink applies the sparse operations
     * without replacing any other part of that row. */
    public Envelope replayDelta(Envelope event, RowDelta delta, boolean predecessorExists) {
        if (!acceptsDelta(delta) || event.op() != Op.UPDATE) throw failure(Reason.DELTA_SEMANTICS_UNPROVEN);
        Object key = identity(event.after(), Reason.UPDATE_KEY_UNPROVEN);
        if (!predecessorExists) throw failure(Reason.PREDECESSOR_UNAVAILABLE);
        return exactPatch(event, delta, key);
    }

    private Envelope exactPatch(Envelope event, RowDelta delta, Object key) {
        var assignment = new LinkedHashMap<String, Object>();
        var removed = new LinkedHashSet<String>();
        for (String field : delta.assignments()) {
            if (!event.after().containsKey(field)) {
                throw new Failure(Reason.UPDATE_AFTER_INCOMPLETE, List.of(field), null);
            }
            assignment.put(checkedPath(field), event.after().get(field));
        }
        for (String field : delta.removals()) removed.add(checkedPath(field));
        return patch(event, key, assignment, removed);
    }

    private String checkedPath(String path) {
        if (!directIdentity && root(path).equals(preservedField)) {
            throw new Failure(Reason.FIELD_COLLISION, List.of(path), null);
        }
        return lookupField(path);
    }

    private Envelope patch(Envelope event, Object key, Map<String, Object> assignment, Set<String> removed) {
        assignment.put(identityField, key);
        return new Envelope(Op.UPDATE, event.ts(), target, Collections.singletonMap(identityField, key),
                assignment, event.schema(), event.positions(), removed);
    }

    /** Advance the local predecessor for another change to the same key in this batch. */
    public Map<String, Object> applyPatch(Map<String, Object> previous, Envelope patch) {
        var next = new LinkedHashMap<>(previous);
        patch.after().forEach((path, value) -> applyPath(next, path, value, false, keyFields));
        patch.removed().forEach(path -> applyPath(next, path, null, true, keyFields));
        return next;
    }

    public record SelectedDeltaKeys(Object previous, Object next) {
        public boolean moved() { return !sameIdentity(previous, next); }
    }

    public boolean acceptsSelectedDelta(Envelope event, RowDelta delta) {
        return delta != null && !delta.completeImages() && !directIdentity && !keyless()
                && (identityField.equals(delta.stableKey()) || keyFields.equals(List.of(delta.stableKey())))
                && event.op() == Op.UPDATE && hasKey(event.before());
    }

    public SelectedDeltaKeys selectedDeltaKeys(Envelope event, RowDelta delta) {
        var selected = new LinkedHashMap<String, Object>();
        for (String field : keyFields) selected.put(field, event.before().get(field));
        Object previous = identity(selected, Reason.UPDATE_OLD_KEY_MISSING);
        applyDelta(selected, event, delta, Set.copyOf(keyFields), keyFields);
        return new SelectedDeltaKeys(previous, identity(selected, Reason.UPDATE_AFTER_INCOMPLETE));
    }

    /** Reconstructs a selected-key update from its fenced predecessor and exact source assignments. */
    public List<Envelope> replaySelectedDelta(Envelope event, RowDelta delta, SelectedDeltaKeys keys,
            Map<String, Object> predecessor, boolean destinationOccupied, long generation, long sequence) {
        String stable = delta.stableKey();
        if (!acceptsSelectedDelta(event, delta) || predecessor == null || event.after() == null
                || event.after().get(stable) == null) throw failure(Reason.PREDECESSOR_UNAVAILABLE);
        var before = restore(predecessor);
        if (before.get(stable) == null || !sameIdentity(before.get(stable), event.after().get(stable))
                || !sameIdentity(identity(before, Reason.PREDECESSOR_UNAVAILABLE), keys.previous())
                || destinationOccupied && !sameIdentity(keys.previous(), keys.next()))
            throw failure(Reason.PREDECESSOR_UNAVAILABLE);
        var after = new LinkedHashMap<>(before);
        applyDelta(after, event, delta, null, keyFields);
        if (!sameIdentity(identity(after, Reason.UPDATE_AFTER_INCOMPLETE), keys.next()))
            throw failure(Reason.UPDATE_KEY_UNPROVEN);
        if (!keys.moved()) return List.of(exactPatch(event, delta, keys.previous()));
        return replay(new Envelope(Op.UPDATE, event.ts(), event.src(), before, after, event.schema(), event.positions()),
                Evidence.complete(generation, sequence));
    }

    // Use only the source-attested operations. A lookup attached to an event can already show
    // later edits to unrelated fields and cannot replace this event's predecessor.
    static Map<String, Object> afterDelta(Envelope event, RowDelta delta, boolean preImage) {
        var key = delta.stableKey();
        // A key-only image cannot distinguish a sparse predecessor from an identity projection.
        if (!preImage || event.op() != Op.UPDATE || event.before() == null || event.before().size() == 1
                || event.after() == null
                || event.before().get(key) == null || event.after().get(key) == null
                || !sameIdentity(event.before().get(key), event.after().get(key))) {
            throw new Failure(Reason.PREDECESSOR_UNAVAILABLE, List.of(key), null);
        }
        return applyVerifiedDelta(event.before(), event, delta);
    }

    /** Apply only the attested paths to a caller-verified predecessor, preserving its nested maps. */
    public static Map<String, Object> applyVerifiedDelta(Map<String, Object> predecessor, Envelope event, RowDelta delta) {
        var after = new LinkedHashMap<>(predecessor);
        applyDelta(after, event, delta, null, List.of(delta.stableKey()));
        return after;
    }

    private static void applyDelta(Map<String, Object> row, Envelope event, RowDelta delta, Set<String> roots,
            List<String> keyFields) {
        for (String path : delta.assignments()) {
            if (roots != null && !roots.contains(root(path))) continue;
            if (event.after() == null || !event.after().containsKey(path))
                throw new Failure(Reason.UPDATE_AFTER_INCOMPLETE, List.of(path), null);
            applyPath(row, path, event.after().get(path), false, keyFields);
        }
        for (String path : delta.removals()) {
            if (roots == null || roots.contains(root(path))) applyPath(row, path, null, true, keyFields);
        }
    }

    private static String root(String path) {
        int dot = path.indexOf('.');
        return dot < 0 ? path : path.substring(0, dot);
    }

    private static void applyPath(Map<String, Object> row, String path, Object value, boolean remove, List<String> keyFields) {
        String head = root(path);
        if (head.equals(path)) {
            if (remove) row.remove(head);
            else row.put(head, value);
            return;
        }
        if (row.containsKey(path)) throw new Failure(Reason.DELTA_SEMANTICS_UNPROVEN, keyFields, null);
        Object original = row.get(head);
        var branch = new LinkedHashMap<String, Object>();
        Object payload = original instanceof ConvertedValue carrier ? carrier.value() : original;
        if (payload instanceof Map<?, ?> object) {
            object.forEach((key, entry) -> {
                if (!(key instanceof String name)) throw new Failure(Reason.DELTA_SEMANTICS_UNPROVEN, keyFields, null);
                branch.put(name, entry);
            });
        } else if (row.containsKey(head)) {
            throw new Failure(Reason.DELTA_SEMANTICS_UNPROVEN, keyFields, null);
        } else if (remove) {
            return;
        }
        applyPath(branch, path.substring(head.length() + 1), value, remove, keyFields);
        row.put(head, original instanceof ConvertedValue carrier
                ? new ConvertedValue(branch, carrier.originType(), carrier.valueKind(),
                        carrier.typeDescription(), carrier.temporalDescription())
                : branch);
    }

    private Envelope insert(Envelope event, Evidence evidence) {
        requireComplete(event.after(), evidence.after(), keyless() ? Reason.KEYLESS_AFTER_INCOMPLETE : Reason.INSERT_AFTER_INCOMPLETE);
        return upsert(event, event.after(), identity(event.after(), Reason.INSERT_AFTER_INCOMPLETE), Set.of());
    }

    private Envelope delete(Envelope event, Evidence evidence) {
        if (keyless()) requireComplete(event.before(), evidence.before(), Reason.KEYLESS_BEFORE_INCOMPLETE);
        return remove(event, identity(event.before(), Reason.DELETE_KEY_MISSING));
    }

    private List<Envelope> update(Envelope event, Evidence evidence) {
        if (keyless()) {
            requireComplete(event.before(), evidence.before(), Reason.KEYLESS_BEFORE_INCOMPLETE);
            requireComplete(event.after(), evidence.after(), Reason.KEYLESS_AFTER_INCOMPLETE);
        }
        var keys = updateKeys(event, evidence);
        if (keyless()) {
            var next = upsert(event, event.after(), keys.next(), removedFields(event.before(), event.after()));
            if (keys.moved()) return List.of(remove(event, keys.previous()), next);
            return List.of(patch(event, keys.next(), new LinkedHashMap<>(next.after()), next.removed()));
        }
        if (keys.moved()) {
            Map<String, Object> after = event.after();
            if (evidence.after() == Image.ASSIGNMENTS) {
                var merged = new LinkedHashMap<>(verifiedPredecessor(evidence, keys.previous()));
                merged.putAll(after);
                after = merged;
            }
            return List.of(remove(event, keys.previous()), upsert(event, after, keys.next(), Set.of()));
        }
        if (evidence.predecessor() != null) verifiedPredecessor(evidence, keys.previous());
        var fields = new LinkedHashMap<String, Object>();
        event.after().forEach((field, value) -> {
            if (!keyFields.contains(field)) fields.put(checkedPath(field), value);
        });
        return List.of(patch(event, keys.previous(), fields, Set.of()));
    }

    /** An absent key component in an assignment keeps its old value. Never infer an old key from a new one. */
    public SelectedDeltaKeys updateKeys(Envelope event, Evidence evidence) {
        Object previous = oldIdentity(event, evidence);
        if (event.after() == null || event.after().isEmpty()) throw failure(Reason.UPDATE_AFTER_INCOMPLETE);
        if (evidence.after() == Image.UNKNOWN) throw failure(Reason.DELTA_SEMANTICS_UNPROVEN);
        Map<String, Object> next = event.after();
        if (evidence.after() == Image.ASSIGNMENTS) {
            var selected = new LinkedHashMap<String, Object>();
            for (String field : keyFields) {
                // oldIdentity already proved either the complete old key or a stable new key.
                // A present null is a legitimate selected-key component, distinct from absence.
                selected.put(field, next.containsKey(field) ? next.get(field) : event.before().get(field));
            }
            next = selected;
            if (evidence.before() != Image.COMPLETE && evidence.keyChange() == KeyChange.UNCHANGED) {
                verifiedPredecessor(evidence, previous);
            }
        }
        var keys = new SelectedDeltaKeys(previous, identity(next, Reason.UPDATE_AFTER_INCOMPLETE));
        if (evidence.keyChange() == KeyChange.UNCHANGED && keys.moved()) throw failure(Reason.UPDATE_KEY_UNPROVEN);
        return keys;
    }

    private Object oldIdentity(Envelope event, Evidence evidence) {
        if (keyless()) return identity(event.before(), Reason.KEYLESS_BEFORE_INCOMPLETE);
        if (hasKey(event.before())) return identity(event.before(), Reason.UPDATE_OLD_KEY_MISSING);
        if (evidence.keyChange() == KeyChange.UNCHANGED && hasKey(event.after())) {
            return identity(event.after(), Reason.UPDATE_KEY_UNPROVEN);
        }
        throw failure(evidence.keyChange() == KeyChange.CHANGED ? Reason.UPDATE_OLD_KEY_MISSING : Reason.UPDATE_KEY_UNPROVEN);
    }

    private Map<String, Object> verifiedPredecessor(Evidence evidence, Object oldIdentity) {
        Predecessor previous = evidence.predecessor();
        if (previous == null || previous.generation() != evidence.generation() || previous.sequence() != evidence.sequence() - 1
                || !sameIdentity(identity(previous.row(), Reason.PREDECESSOR_UNAVAILABLE), oldIdentity)) {
            throw failure(Reason.PREDECESSOR_UNAVAILABLE);
        }
        return previous.row();
    }

    Object identity(Map<String, Object> row, Reason missing) {
        if (row == null || !keyless() && !hasKey(row)) throw failure(missing);
        try {
            if (keyless()) return new Bytes((byte) 0, RowKeyV1.digest(row));
            Map<String, Object> selected = new LinkedHashMap<>();
            for (String field : keyFields) selected.put(field, row.get(field));
            RowKeyV1.encode(selected);
            return keyFields.size() == 1 ? row.get(keyFields.getFirst()) : immutable(selected);
        } catch (RowKeyV1.UnsupportedValueException unsupported) {
            throw new Failure(Reason.VALUE_UNSUPPORTED, List.of(unsupported.path(), unsupported.logicalType()), unsupported);
        }
    }

    private Envelope upsert(Envelope event, Map<String, Object> row, Object key, Set<String> removed) {
        Map<String, Object> projected = new LinkedHashMap<>(row);
        if (!directIdentity) {
            if (projected.containsKey(preservedField)) throw new Failure(Reason.FIELD_COLLISION, List.of(preservedField), null);
            if (projected.containsKey(identityField)) projected.put(preservedField, projected.remove(identityField));
            projected.put(identityField, key);
        }
        Set<String> projectedRemoved = new LinkedHashSet<>();
        for (String field : removed) projectedRemoved.add(field.equals(identityField) && !directIdentity ? preservedField : field);
        return new Envelope(Op.INSERT, event.ts(), target, null, projected, event.schema(), event.positions(), projectedRemoved);
    }

    private Envelope remove(Envelope event, Object key) {
        Map<String, Object> before = new LinkedHashMap<>();
        before.put(identityField, key);
        return new Envelope(Op.DELETE, event.ts(), target, before, null, event.schema(), event.positions());
    }

    private Set<String> removedFields(Map<String, Object> before, Map<String, Object> after) {
        if (before == null) return Set.of();
        Set<String> removed = new LinkedHashSet<>(before.keySet());
        removed.removeAll(after.keySet());
        return removed;
    }

    private boolean hasKey(Map<String, Object> row) {
        return row != null && keyFields.stream().allMatch(row::containsKey);
    }

    private boolean keyless() { return keyFields.isEmpty(); }

    Failure failure(Reason reason) { return new Failure(reason, keyFields, null); }

    private void requireComplete(Map<String, Object> row, Image image, Reason reason) {
        if (row == null || image != Image.COMPLETE) throw failure(reason);
    }

    private static boolean sameIdentity(Object left, Object right) {
        Map<String, Object> leftRow = new LinkedHashMap<>();
        leftRow.put("key", left);
        Map<String, Object> rightRow = new LinkedHashMap<>();
        rightRow.put("key", right);
        return Arrays.equals(RowKeyV1.encode(leftRow), RowKeyV1.encode(rightRow));
    }

    private static Map<String, Object> immutable(Map<String, Object> row) {
        return Collections.unmodifiableMap(new LinkedHashMap<>(row));
    }
}
