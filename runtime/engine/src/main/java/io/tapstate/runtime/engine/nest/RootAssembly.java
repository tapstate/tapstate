package io.tapstate.runtime.engine.nest;

import static io.tapstate.runtime.engine.nest.NestStateEncoding.*;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.dsl.RollupFold;
import io.tapstate.core.dsl.aggregate.RollupElement;
import io.tapstate.core.dsl.aggregate.RollupError;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.runtime.engine.ReplayFloor;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serial;
import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

/**
 * One nested document under assembly: the root row, the tree of elements attached beneath it, and the
 * tombstones that keep a replay from undoing a deletion. It is the state a stateful nest node holds per
 * root key, mutated in place as events arrive and rendered into the document that goes downstream.
 *
 * <p><b>Every mutation carries an order and the higher order wins.</b> A mutation whose order is not
 * strictly greater than what the element already holds is refused and reported as no change, so a
 * replay, a re-delivered snapshot row and an out-of-order arrival all converge on the same document. A
 * tie keeps what is already there: two events that compare equal are never two versions of one row.
 *
 * <p><b>A delete leaves a versioned tombstone; it never drops the element.</b> The element disappears
 * from the document but its order — and the subtree hanging beneath it — stay behind, so an insert
 * replayed from beneath it stays deleted while a genuine rebuild above it brings the element back with
 * everything that had been attached to it. Dropping the entry instead would let any replay resurrect
 * deleted data, and would lose a subtree that no later event will resend.
 *
 * <p><b>Deleting the root keeps its elements attached</b>, for the same reason and by the same means: a
 * root tombstone is this assembly with the root marked absent, not a small object that replaces it.
 * Reclaiming the whole key is a memory optimisation performed elsewhere, under its own conditions, and
 * is never what makes the deletion correct.
 *
 * <p><b>An element hangs under the row its join key points at, not under a level.</b> Elements are
 * placed by the path of field names from the root, so two embeds side by side stay apart even when
 * their rows carry the same key value — a policy 77 and an order 77 are different parents. A child
 * whose parent row has not arrived is held until it does and then attached, which is what lets a deep
 * row travel with nothing but its own parent's key. Held children are state like any other: they
 * survive being stored and restored, and a delete held that way still wins over an insert replayed
 * from beneath it.
 *
 * <p><b>Every change taken in is held until a document carrying it goes out</b>, and
 * {@link #lowestHeldByChain()} is what a vertex reports so the durable frontier can be kept below it.
 * Let the frontier past a change that is still here and a restart neither replays it nor finds it,
 * leaving the document an element short with nothing anywhere to signal it. Two quite different things
 * are held that way: a child whose ancestor has not arrived, put where no sink can see it; and anything
 * absorbed into a document that did not go out — while the root is absent nothing is rendered at all, so
 * an element can be attached, in its right place, and still have been shown to nobody. {@link
 * #documentSent()} is what releases them, and only a whole document does: what goes out for a deleted
 * root is its key, which carries no element with it.
 *
 * <p><b>A document is rendered only while the root is present.</b> Until the root arrives, and again
 * once it is deleted, there is no document at all, whatever triggered the render — a child arriving, an
 * emit window closing, a move finishing. A rootless skeleton would become a permanent ghost document
 * downstream. The deletion of the root is not an assembled document and is not governed by this:
 * emitting it is the caller's business.
 *
 * <p>An array embed with no live element renders an empty array; an object embed with none omits its
 * field rather than rendering null. Object and flat both require at most one
 * matching row at the input position being evaluated.
 *
 * <p>An element's identity is taken when it first appears. A row whose identity value changes later is
 * a structural key change, which this state does not track: its existing children stay where they are.
 *
 * <p>Field maps handed in are copied and the rendered document is built fresh each time, so neither
 * side can mutate the other's data. {@link Serializable} because this state outlives a single run.
 *
 * <p>An order is never null. A null order is an engine invariant violation and crashes bare rather
 * than being reported as a diagnosable error: comparing it would silently reorder data instead.
 */
public final class RootAssembly implements Serializable {

    /**
     * Said rather than derived, so this state's identity does not move when its fields do. Derived, it
     * changes with every field added or dropped, and every document already written becomes unreadable on
     * the first key that has to come back from the cold layer - an upgrade that looked clean until the
     * first miss. Held still, bytes written before a field existed still load, and that field reads back
     * at its zero. Bump this deliberately when that is the wrong answer and the old bytes should be
     * refused outright instead.
     *
     * <p>Bumped to 2 when what a document holds stopped being wrapped in a type of its own: bytes written
     * before that name a class this build does not have, so they cannot be read at all. Refusing them on
     * the identity says that; letting them through says it as a missing class, from inside a read of a
     * key that had gone cold, which is the same outcome reported as something else entirely.
     */
    private static final long serialVersionUID = 2L;

    // Null on legacy bytes. Only creation of a new root may initialize a never-emitted history.
    private transient NestOutputHistory outputHistory;
    private transient RootDeletion rootDeletion;

    record RootDeletion(NestOutputHistory previous, Map<String, ChainPosition> input,
            Map<String, ChainPosition> coverage, List<Object> root) implements Serializable {
        RootDeletion {
            // A UID 2 stream written before the BSON transition has no explicit root component.
            if (root != null) root = Collections.unmodifiableList(new ArrayList<>(root));
            Objects.requireNonNull(previous);
            input = Map.copyOf(input);
            coverage = Map.copyOf(coverage);
        }
    }

    RootDeletion rootDeletion() { return rootDeletion; }

    void retainRootDeletion(NestOutputHistory previous, Map<String, ChainPosition> input,
            Map<String, ChainPosition> coverage, List<Object> root) {
        rootDeletion = new RootDeletion(previous, input, coverage, root);
    }

    // The post-delete history is invisible even when the target has not received its delete.
    // An empty key image records an intentional no-op (for example a filtered root).
    record PendingDelete(List<Object> root, Map<String, Object> before,
            Map<String, ChainPosition> covered) implements Serializable {
        PendingDelete {
            root = Collections.unmodifiableList(new ArrayList<>(root));
            before = Collections.unmodifiableMap(new LinkedHashMap<>(before));
            covered = Map.copyOf(covered);
        }
    }

    private transient PendingDelete pendingDelete;

    PendingDelete pendingDelete() { return pendingDelete; }

    void rememberDelete(List<Object> key, Map<String, Object> before, Map<String, ChainPosition> covered) {
        pendingDelete = new PendingDelete(key, before, covered);
    }

    // Keep the UID 2 field list for ordinary roots. Only selected targets need extension data.
    @Serial
    private void writeObject(ObjectOutputStream out) throws IOException {
        out.defaultWriteObject();
        if (rootDeletion != null) out.writeByte(2);
        if (outputHistory != null) outputHistory.writeTo(out);
        if (rootDeletion != null) out.writeObject(rootDeletion);
        if (pendingDelete != null) {
            out.write(1);
            out.writeObject(pendingDelete);
        }
    }

    @Serial
    @SuppressWarnings("unchecked")
    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
        var fields = in.readFields();
        rootKeyOnly = fields.get("rootKeyOnly", false);
        rootFields = (Map<String, Object>) fields.get("rootFields", null);
        rootOrder = (SourceOrder) fields.get("rootOrder", null);
        rootPresent = fields.get("rootPresent", false);
        missingObjectReferences = (Set<MissingObjectReference>) fields.get("missingObjectReferences", null);
        flatFields = (Map<String, Set<String>>) fields.get("flatFields", null);
        children = (Map<String, Map<List<Object>, ElementNode>>) fields.get("children", null);
        leafDepartures = (Map<ElementRef, LeafDeparture>) fields.get("leafDepartures", null);
        byIdentity = (Map<List<String>, Map<Object, ElementNode>>) fields.get("byIdentity", null);
        waiting = (Map<WaitingOn, List<Pending>>) fields.get("waiting", null);
        fromRoot = (Absorbed) fields.get("fromRoot", null);
        heldElements = (List<NestElement>) fields.get("heldElements", null);
        // Earlier selected roots used a regular object field. Its absence on an older root
        // means no historical proof, including when the stream contains no optional data.
        if (fields.getObjectStreamClass().getField("outputHistory") != null) {
            outputHistory = (NestOutputHistory) fields.get("outputHistory", null);
        } else {
            int version = in.read();
            if (version == 2) {
                outputHistory = NestOutputHistory.readFrom(in, in.readUnsignedByte());
                rootDeletion = (RootDeletion) in.readObject();
            } else if (version >= 0) {
                outputHistory = NestOutputHistory.readFrom(in, version);
                int receipt = in.read();
                if (receipt == 1) pendingDelete = (PendingDelete) in.readObject();
                else if (receipt != -1) throw new java.io.InvalidObjectException("unknown root delete version");
            }
        }
    }

    NestOutputHistory outputHistory() {
        return outputHistory;
    }

    void outputHistory(NestOutputHistory history) {
        outputHistory = Objects.requireNonNull(history);
    }

    /** Encode an isolated stopped candidate, restoring the original even when encoding fails. */
    byte[] encodeCandidate(NestOutputHistory candidate) {
        var original = outputHistory;
        var originalDelete = pendingDelete;
        var deletion = rootDeletion;
        try {
            outputHistory = candidate;
            if (candidate == null || original == null || !candidate.outputs().keySet().equals(original.outputs().keySet())) {
                pendingDelete = null;
                rootDeletion = null;
            }
            return NestStateEncoding.encode(this);
        } finally {
            outputHistory = original;
            pendingDelete = originalDelete;
            rootDeletion = deletion;
        }
    }

    Map<String, Object> coldState() {
        var nodes = new ColdNodes();
        var state = doc("rootRow", value(rootFields), "rootOrder", order(rootOrder), "rootPresent", rootPresent,
                "flatFields", flatFields == null ? null : entries(flatFields, NestStateEncoding::value, keys -> array(keys, NestStateEncoding::value)),
                "missing", missingObjectReferences == null ? null : array(missingObjectReferences,
                        ref -> doc("path", array(ref.path(), NestStateEncoding::value), "namespace", value(ref.namespace()), "key", value(ref.key()))),
                "children", nodes.encodeChildren(children),
                "byIdentity", entries(byIdentity, path -> array(path, NestStateEncoding::value), index -> entries(index, NestStateEncoding::value, nodes::id)),
                "waiting", entries(waiting, on -> doc("path", array(on.pathId(), NestStateEncoding::value), "identity", value(on.identity())),
                        bucket -> array(bucket, pending -> doc("held", element(pending.held()),
                                "node", pending.node() == null ? null : nodes.id(pending.node())))),
                "rootLowest", positions(fromRoot.lowest), "rootHighest", positions(fromRoot.highest),
                "held", array(heldElements, NestStateEncoding::element), "history", history(outputHistory),
                "nodes", nodes.documents);
        if (rootKeyOnly) state.put("rootKeyOnly", true);
        if (leafDepartures != null) {
            // Direct leaf slots only need their embed path and element key.
            state.put("leafDepartures", entries(leafDepartures,
                    slot -> doc("path", array(slot.pathId(), NestStateEncoding::value), "key", value(slot.elementKey())),
                    departure -> doc("order", order(departure.order()), "covered", orders(departure.covered()))));
        }
        if (rootDeletion != null) {
            state.put("rootDeletion", doc("version", i32(1), "root", value(rootDeletion.root()),
                    "previous", history(rootDeletion.previous()), "input", positions(rootDeletion.input()),
                    "coverage", positions(rootDeletion.coverage())));
        }
        if (pendingDelete != null) {
            state.put("pendingDelete", doc("version", i32(1), "root", value(pendingDelete.root()),
                    "emitted", !pendingDelete.before().isEmpty(), "before", value(pendingDelete.before()),
                    "covered", positions(pendingDelete.covered())));
        }
        return state;
    }

    static RootAssembly fromColdState(Fields state) {
        var root = new RootAssembly();
        root.rootFields = row(state.get("rootRow"));
        root.rootKeyOnly = state.document().containsKey("rootKeyOnly") && state.bool("rootKeyOnly");
        root.rootOrder = readOrder(state.get("rootOrder"));
        root.rootPresent = state.bool("rootPresent");
        if (root.rootPresent && (root.rootFields == null || root.rootOrder == null)) throw new IllegalArgumentException();
        Object flat = state.get("flatFields");
        root.flatFields = flat == null ? null : map(flat, NestStateEncoding::string,
                keys -> set(strings(keys)));
        Object missing = state.get("missing");
        root.missingObjectReferences = missing == null ? null : set(readArray(missing, encoded -> {
            var ref = fields(encoded);
            return new MissingObjectReference(strings(ref.get("path")), ref.text("namespace"), tuple(ref.get("key")));
        }));
        var documents = readArray(state.get("nodes"), NestStateEncoding::fields);
        var nodes = documents.stream().map(node -> {
            var restored = new ElementNode(row(node.get("row")), requiredOrder(node.get("order")), Map.of());
            restored.replicaKey = node.document().containsKey("replicaKey") && node.bool("replicaKey");
            if (restored.replicaKey && (restored.fields == null || restored.fields.isEmpty())) throw new IllegalArgumentException();
            restored.deletedAt = readOrders(node.get("deletedAt"));
            if (!restored.deleted() && !restored.deletedAt.isEmpty()) throw new IllegalArgumentException();
            return restored;
        }).toList();
        Function<Object, ElementNode> link = id -> nodes.get(readInt(id));
        for (int i = 0; i < documents.size(); i++) {
            nodes.get(i).children.putAll(ColdNodes.decodeChildren(documents.get(i).get("children"), link));
        }
        root.children = ColdNodes.decodeChildren(state.get("children"), link);
        root.byIdentity = map(state.get("byIdentity"), NestStateEncoding::strings,
                index -> map(index, NestStateEncoding::readValue, link));
        root.waiting = map(state.get("waiting"), encoded -> {
            var on = fields(encoded);
            return new WaitingOn(strings(on.get("path")), readValue(on.get("identity")));
        }, bucket -> new ArrayList<>(readArray(bucket, encoded -> {
            var pending = fields(encoded);
            Object node = pending.get("node");
            return new Pending(readElement(pending.get("held")), node == null ? null : link.apply(node));
        })));
        root.fromRoot.lowest.putAll(readPositions(state.get("rootLowest")));
        root.fromRoot.highest.putAll(readPositions(state.get("rootHighest")));
        root.heldElements = new ArrayList<>(readArray(state.get("held"), NestStateEncoding::readElement));
        root.outputHistory = readHistory(state.get("history"));
        if (state.document().containsKey("leafDepartures")) {
            root.leafDepartures = map(state.get("leafDepartures"), encoded -> {
                var slot = fields(encoded);
                return new ElementRef(strings(slot.get("path")), null, tuple(slot.get("key")), null);
            }, encoded -> {
                var departure = fields(encoded);
                return new LeafDeparture(requiredOrder(departure.get("order")), readOrders(departure.get("covered")));
            });
        }
        if (state.document().containsKey("rootDeletion")) {
            var receipt = state.fields("rootDeletion");
            var previous = readHistory(receipt.get("previous"));
            if (receipt.integer("version") != 1 || root.rootPresent || root.rootOrder == null
                    || state.document().containsKey("pendingDelete") || root.outputHistory == null || previous == null
                    || !previous.outputs().keySet().equals(root.outputHistory.outputs().keySet())
                    || root.outputHistory.outputs().values().stream().anyMatch(NestOutputHistory.Last::visible)) {
                throw new IllegalArgumentException();
            }
            Object key = receipt.get("root");
            root.retainRootDeletion(previous, readPositions(receipt.get("input")),
                    readPositions(receipt.get("coverage")), key == null ? null : tuple(key));
        }
        if (state.document().containsKey("pendingDelete")) {
            var receipt = state.fields("pendingDelete");
            if (receipt.integer("version") != 1 || root.rootPresent || root.rootOrder == null || root.outputHistory == null
                    || root.outputHistory.outputs().values().stream().anyMatch(NestOutputHistory.Last::visible)) {
                throw new IllegalArgumentException();
            }
            var before = row(receipt.get("before"));
            if (before == null || receipt.bool("emitted") == before.isEmpty()) throw new IllegalArgumentException();
            root.rememberDelete(tuple(receipt.get("root")), before, readPositions(receipt.get("covered")));
        }
        return root;
    }

    /** Visit distinct slots even when two parents have elements with identical array keys. */
    private List<Map<List<Object>, ElementNode>> slotsAt(List<String> path) {
        return slotsAt(children, path, false);
    }

    private static List<Map<List<Object>, ElementNode>> slotsAt(
            Map<String, Map<List<Object>, ElementNode>> children, List<String> path, boolean visibleOnly) {
        var slots = new ArrayList<Map<List<Object>, ElementNode>>();
        var first = children.get(path.getFirst());
        if (first != null) slots.add(first);
        for (int depth = 1; depth < path.size(); depth++) {
            var next = new ArrayList<Map<List<Object>, ElementNode>>();
            for (var slot : slots) {
                for (var element : slot.values()) {
                    if (visibleOnly && !element.visible()) continue;
                    var nested = element.children.get(path.get(depth));
                    if (nested != null) next.add(nested);
                }
            }
            slots = next;
        }
        return slots;
    }

    void compactChildren(NestInbound edge, List<String> rowKey) {
        compactChildren(edge, rowKey, List.of());
    }

    void compactChildren(NestInbound edge, List<String> rowKey, List<String> retained) {
        if (rowKey.isEmpty()) return;
        for (var slot : slotsAt(edge.pathId())) for (var node : slot.values()) {
            node.image = null;
            if (node.deleted() || node.replicaKey) continue;
            var key = new LinkedHashMap<String, Object>();
            for (var field : rowKey) {
                if (!node.fields.containsKey(field)) throw NestStateEncoding.unreadable(edge.alias(), "replica-key");
                key.put(field, node.fields.get(field));
            }
            // A missing predicate is a non-match even when a newer replica has acquired the field.
            for (var field : retained) key.put(field, node.fields.get(field));
            for (var field : edge.keyFields()) if (node.fields.containsKey(field)) key.put(field, node.fields.get(field));
            for (var field : edge.elementKey()) if (node.fields.containsKey(field)) key.put(field, node.fields.get(field));
            node.fields = key;
            node.replicaKey = true;
        }
    }

    // The same physical row may still be named in two slots during a move. Read it once, then
    // check each slot independently. A current image never establishes a historical relationship.
    static void resolveChildren(Collection<RootAssembly> roots, NestInbound edge,
            NestBinding.ReplicaSnapshotRows rows, ElementRef transfer, boolean transferring) {
        var path = edge.pathId();
        if (transfer != null) {
            int depth = transfer.pathId().size();
            if (path.size() <= depth || !path.subList(0, depth).equals(transfer.pathId())) return;
            path = path.subList(depth, path.size());
        }
        var fields = rows.rowKey(edge.ordinal());
        var keys = new LinkedHashMap<Object, Map<String, Object>>();
        var nodes = new LinkedHashMap<Object, List<ElementNode>>();
        for (var root : roots) {
            if (!root.rootPresent && !transferring) continue;
            var parent = transfer == null ? root.children : Objects.requireNonNull(root.nodeAt(transfer), "verified transfer subtree").children();
            for (var slot : slotsAt(parent, path, !transferring)) {
                for (var node : slot.values()) {
                    if (!node.replicaKey || node.image != null) continue;
                    var identity = fields.stream().map(node.fields::get).toList();
                    keys.putIfAbsent(identity, node.fields);
                    nodes.computeIfAbsent(identity, ignored -> new ArrayList<>()).add(node);
                }
            }
        }
        if (keys.isEmpty()) return;
        var selected = rows.selected(edge.ordinal(), keys);
        nodes.forEach((key, targets) -> {
            var row = selected.get(key);
            for (var node : targets) {
                // Compact fields are the physical and logical identities, local key and relation columns.
                var retained = List.copyOf(node.fields.keySet());
                boolean matches = row != null && !row.isEmpty()
                        && NestKeys.valuesOf(node.fields, retained).equals(NestKeys.valuesOf(row, retained));
                node.image = matches ? row : Map.of();
            }
        });
    }

    /**
     * The tree, waiting buckets and identity index can name the same mutable node. Store the
     * node once and reconstruct its shared identity using local document ordinals.
     */
    private static final class ColdNodes {
        private final Map<ElementNode, Integer> ids = new java.util.IdentityHashMap<>();
        private final List<Object> documents = new ArrayList<>();

        Object id(ElementNode node) {
            Integer found = ids.get(node);
            if (found != null) return i32(found);
            int ordinal = documents.size();
            ids.put(node, ordinal);
            documents.add(null);
            var stored = doc("row", value(node.fields), "order", order(node.order),
                    "deletedAt", orders(node.deletedAt), "children", encodeChildren(node.children));
            if (node.replicaKey) stored.put("replicaKey", true);
            documents.set(ordinal, stored);
            return i32(ordinal);
        }

        Object encodeChildren(Map<String, Map<List<Object>, ElementNode>> children) {
            return entries(children, NestStateEncoding::value, child -> entries(child, NestStateEncoding::value, this::id));
        }

        static Map<String, Map<List<Object>, ElementNode>> decodeChildren(Object encoded, Function<Object, ElementNode> link) {
            return map(encoded, NestStateEncoding::string, children -> map(children, NestStateEncoding::tuple, link));
        }
    }

    private boolean rootKeyOnly;
    private transient Map<String, Object> rootImage;

    boolean awaitingRootChange() {
        return rootPresent && rootKeyOnly && rootImage != null && rootImage.isEmpty();
    }

    /** Only the batch performing a render can own business values. */
    void compact(NestRelations relations) {
        rootImage = null;
        if (rootPresent && !rootKeyOnly) {
            rootFields = relations.select(List.of(), rootFields);
            rootKeyOnly = true;
        }
        compactTree(relations, children, List.of());
        heldElements.replaceAll(relations::select);
        for (var bucket : waiting.values()) {
            bucket.replaceAll(pending -> {
                var held = relations.select(pending.held());
                if (pending.node() != null) compactNode(relations, pending.node(), held.ref().pathId());
                return new Pending(held, pending.node());
            });
        }
    }

    private static void compactTree(NestRelations relations, Map<String, Map<List<Object>, ElementNode>> tree,
            List<String> parent) {
        tree.forEach((field, slot) -> {
            var path = deeper(parent, field);
            for (var node : slot.values()) compactNode(relations, node, path);
        });
    }

    private static void compactNode(NestRelations relations, ElementNode node, List<String> path) {
        node.image = null;
        if (!node.deleted() && !node.replicaKey) {
            node.fields = relations.select(path, node.fields);
            node.replicaKey = true;
        }
        compactTree(relations, node.children, path);
    }

    void requestRows(NestRelations.Batch batch) {
        if (!rootPresent) return;
        if (rootKeyOnly && rootImage == null) batch.add(List.of(), rootFields, rootOrder, row -> rootImage = row);
        requestChildren(batch, children, List.of());
    }

    private static void requestChildren(NestRelations.Batch batch,
            Map<String, Map<List<Object>, ElementNode>> tree, List<String> parent) {
        tree.forEach((field, slot) -> {
            var path = deeper(parent, field);
            for (var node : slot.values()) {
                if (node.deleted()) continue;
                if (node.replicaKey && node.image == null) batch.add(path, node.fields, node.order, row -> node.image = row);
                requestChildren(batch, node.children, path);
            }
        });
    }

    private Map<String, Object> rootFields;

    private SourceOrder rootOrder;
    private boolean rootPresent;

    /** Null in older serialized state means that reference completeness must be re-determined. */
    private Set<MissingObjectReference> missingObjectReferences = new LinkedHashSet<>();

    private record MissingObjectReference(List<String> path, String namespace, List<Object> key)
            implements Serializable {
        private static final long serialVersionUID = 1L;

        private MissingObjectReference {
            path = List.copyOf(path);
            key = List.copyOf(key);
        }
    }

    /**
     * Top-level fields each flat embed has contributed in any emitted version of this document. A sink
     * applies rows by setting present fields, so a later delete or narrower row must name the old fields
     * explicitly. Persisted because the removal may arrive after a restart, and path-scoped because two
     * flat embeds with disjoint models may independently gain and lose fields.
     *
     * <p>Null is the safe value when state written before this field is read: those builds had no flat
     * shape, so they could not have emitted a field that this set now owes a removal for.
     */
    private Map<String, Set<String>> flatFields = new LinkedHashMap<>();

    /** The embeds directly under the root: field name, then element key. */
    private Map<String, Map<List<Object>, ElementNode>> children = new LinkedHashMap<>();

    /** The last tracked departure per direct leaf slot, retained at this root's address. Null on legacy roots. */
    private Map<ElementRef, LeafDeparture> leafDepartures;

    private record LeafDeparture(SourceOrder order, Map<String, SourceOrder> covered) implements Serializable { }

    /** Which element each identity value names, per embed — how a child finds the row it hangs under. */
    private Map<List<String>, Map<Object, ElementNode>> byIdentity = new LinkedHashMap<>();

    /** Children whose parent row has not arrived yet, by the parent they are waiting for. */
    private Map<WaitingOn, List<Pending>> waiting = new LinkedHashMap<>();

    /**
     * What the root row has contributed since the last thing carrying it went out. Kept apart from the
     * elements by what carries it out again: a rendered document carries the root row and every element, so
     * both are released by one; the key row of a deleted root carries the root's own change alone, and
     * releasing the elements with it would say they had been shown when a key row holds none of them.
     */
    private Absorbed fromRoot = new Absorbed();

    /**
     * Every element change taken in since the last document went out, one entry each rather than merged.
     * They are merged for the bound they report and would take far less room that way, but each is also
     * what a document going out covers on its chain, and a merged low-water mark cannot say which
     * positions those were.
     */
    private List<NestElement> heldElements = new ArrayList<>();

    /** Whether a later root input has already reused or removed this key. */
    boolean rootHasPassed(SourceOrder order) {
        return rootOrder != null && rootOrder.compareTo(order) > 0;
    }

    boolean hasRootAt(SourceOrder order) {
        return rootPresent && order.equals(rootOrder);
    }

    boolean rootDeletedAt(SourceOrder order) {
        return !rootPresent && order.equals(rootOrder);
    }

    /**
     * An accepted root clears its reference snapshot. Sending that root records the snapshot, even
     * when it names no referenced objects. Queuing a replay must preserve this evidence across drains.
     */
    boolean rootSentAt(SourceOrder order) {
        return rootPresent && order.equals(rootOrder) && missingObjectReferences != null;
    }

    boolean matchesStoredKey(NestVertex vertex, String stateKey) {
        if (rootOrder == null) return false;
        // A tombstone no longer has identity fields. Its history must independently prove
        // that no target is visible, and it cannot supply a new document identity.
        if (!rootPresent) return rootFields == null;
        if (rootFields == null) return false;
        var key = NestKeys.valuesOf(rootFields, vertex.partitionKey(), vertex.mapName());
        return !key.contains(null) && NestStateKeys.nameOf(key).equals(stateKey);
    }

    /** A cold compact row has identities for routing, but no historical child image. */
    boolean hasCompactChildren() {
        if (rootKeyOnly || hasCompactNodes(children)) return true;
        for (var bucket : waiting.values()) {
            for (var pending : bucket) {
                var node = pending.node();
                if (node != null && (node.replicaKey || hasCompactNodes(node.children))) return true;
            }
        }
        return false;
    }

    private static boolean hasCompactNodes(Map<String, Map<List<Object>, ElementNode>> slots) {
        for (var slot : slots.values()) {
            for (var node : slot.values()) {
                if (node.replicaKey || hasCompactNodes(node.children)) return true;
            }
        }
        return false;
    }

    boolean hasUnreleasedOutput() {
        return holdsAnything() || (rootPresent && missingObjectReferences == null);
    }

    /** Orders retained in a legacy assembly, including tombstones. Released connector tokens are gone. */
    void visitStoredOrders(java.util.function.BiConsumer<List<String>, SourceOrder> visitor) {
        visitor.accept(List.of(), rootOrder);
        visitStoredOrders(children, List.of(), visitor);
        if (leafDepartures != null) {
            leafDepartures.forEach((slot, departure) -> visitor.accept(slot.pathId(), departure.order()));
        }
    }

    private static void visitStoredOrders(Map<String, Map<List<Object>, ElementNode>> children, List<String> parent,
            java.util.function.BiConsumer<List<String>, SourceOrder> visitor) {
        children.forEach((field, elements) -> {
            var path = deeper(parent, field);
            for (var element : elements.values()) {
                visitor.accept(path, element.order());
                visitStoredOrders(element.children(), path, visitor);
            }
        });
    }

    /** The existing state may have been sent before a restart lost the target acknowledgement. */
    void coverRootReplay(Map<String, ChainPosition> positions) {
        fromRoot.add(positions);
    }

    /** Whether the root row is currently in the document — false before it arrives and after it is deleted. */
    public boolean rootPresent() {
        return rootPresent;
    }

    /**
     * Applies the root row of an insert, update or snapshot read. Returns whether the assembly changed:
     * an order at or beneath the root's own is refused.
     */
    public boolean applyRoot(Map<String, Object> fields, SourceOrder order) {
        return applyRoot(fields, order, Map.of());
    }

    /**
     * The same, taking note of where the change came from so the frontier stays below it until a document
     * carrying it goes out. A change refused as too old takes no note: whoever sent the one that beat it
     * has already shown this spot, and holding for a change that will never be rendered pins the chain.
     */
    public boolean applyRoot(Map<String, Object> fields, SourceOrder order,
            Map<String, ChainPosition> positions) {
        Objects.requireNonNull(fields, "fields");
        Objects.requireNonNull(order, "order");
        Objects.requireNonNull(positions, "positions");
        if (!wins(order, rootOrder)) {
            return false;
        }
        pendingDelete = null;
        rootKeyOnly = false;
        rootImage = null;
        rootFields = copyOf(fields);
        rootOrder = order;
        rootPresent = true;
        rootDeletion = null;
        missingObjectReferences = null;
        fromRoot.add(positions);
        return true;
    }

    /**
     * Takes note of a change that alters what this document renders without altering anything it holds -
     * an edit to a row it points at, which is read out of that row's own namespace when the document is
     * drawn rather than kept here.
     *
     * <p>Held beside the root's own positions and released by the same send, because a send is what carries
     * the edit downstream: nothing else does. Until then the frontier has to stay below it, or an edit that
     * reached no sink would be neither delivered nor replayable, and every document pointing at that row
     * would come back from a restart quietly stale.
     *
     * <p>Nothing is absorbed for a document that is not there. A word arriving for a root that has not
     * turned up, or has been deleted, wakes nothing and covers nothing - and holding its position would pin
     * the chain on a document that will never be drawn again. The edit is not lost by that: the row it
     * changed is already filed, so a root arriving later renders from what the row says now.
     */
    public boolean absorb(Map<String, ChainPosition> positions) {
        return absorb(positions, true);
    }

    boolean absorb(Map<String, ChainPosition> positions, boolean last) {
        Objects.requireNonNull(positions, "positions");
        if (!rootPresent) {
            return false;
        }
        // Every outstanding document holds the watermark. Only the logical tail carries the token.
        if (last) fromRoot.add(positions);
        else lowest(fromRoot.lowest, positions);
        return true;
    }

    /**
     * Marks the root deleted at {@code order}, keeping every element attached for a root that returns.
     * Returns whether the assembly changed.
     */
    public boolean deleteRoot(SourceOrder order) {
        return deleteRoot(order, Map.of());
    }

    /** The same, taking note of where the deletion came from — see {@link #applyRoot}. */
    public boolean deleteRoot(SourceOrder order, Map<String, ChainPosition> positions) {
        Objects.requireNonNull(order, "order");
        Objects.requireNonNull(positions, "positions");
        if (!wins(order, rootOrder)) {
            return false;
        }
        pendingDelete = null;
        rootFields = null;
        rootKeyOnly = false;
        rootImage = null;
        rootOrder = order;
        rootPresent = false;
        rootDeletion = null;
        missingObjectReferences = new LinkedHashSet<>();
        fromRoot.add(positions);
        return true;
    }

    /**
     * Applies one element's row — an update of an element already there keeps its place in the array and
     * the children beneath it. Returns whether the assembly changed; a child held for a parent that has
     * not arrived has changed it. {@code positions} is where the change came from on the chains that
     * carried it, kept only while it is held, so the frontier can be told to stay below it.
     */
    public boolean applyElement(ElementRef ref, Map<String, Object> fields, SourceOrder order,
            Map<String, ChainPosition> positions) {
        Objects.requireNonNull(fields, "fields");
        return mutate(new NestElement(ref, fields, order, positions));
    }

    /**
     * Deletes one element, leaving a tombstone at {@code order} and its subtree in place. Returns
     * whether the assembly changed.
     */
    public boolean deleteElement(ElementRef ref, SourceOrder order, Map<String, ChainPosition> positions) {
        return mutate(new NestElement(ref, null, order, positions));
    }

    /**
     * Applies one element's change — the row it carries, or its deletion. Returns whether the assembly
     * changed.
     */
    public boolean take(NestElement change) {
        Objects.requireNonNull(change, "change");
        return mutate(change);
    }

    /** Replace the bounded projection without disturbing root history or outstanding positions. */
    void replaceMembership(List<NestElement> elements) {
        children.clear();
        byIdentity.clear();
        // Only the cause carries input positions. Projected elements are not independent inputs.
        heldElements.removeIf(element -> element.positions().isEmpty());
        for (var element : elements) take(element);
    }

    /**
     * Whether this document is holding anything the durable frontier has to stay below — asked far more
     * often than what, and answered without building it.
     */
    public boolean holdsAnything() {
        return !heldElements.isEmpty() || !waiting.isEmpty() || !fromRoot.lowest.isEmpty();
    }

    /**
     * How many changes this document has taken in and not passed on, wherever each of them is waiting: the
     * ones absorbed into the tree while the root is absent, and the ones parked for an ancestor that has not
     * arrived. Both are a change consumed and shown to nobody, which is the quantity a pending limit is
     * about; what ends each wait differs, what it costs to wait does not.
     *
     * <p>Counted by change rather than by element, unlike {@link #elements()}. One element written a
     * thousand times under an absent root is one element and a thousand changes held against it, and this is
     * the count that says so.
     */
    public long pending() {
        long parked = 0L;
        for (List<Pending> bucket : waiting.values()) {
            parked += bucket.size();
        }
        return heldElements.size() + parked;
    }

    /**
     * Moves one element from the parent {@code from} names to the parent {@code to} names, within this
     * root. **The whole node travels, children and all** — moving only the row would strand the subtree
     * beneath it, and nothing will ever resend those descendants. Returns whether the assembly changed.
     *
     * <p>When the new parent has not arrived yet the element is held rather than left where it was:
     * the source has already said it belongs elsewhere, so showing the old placement states a
     * relationship that is no longer true, and if the new parent never arrives that stays wrong for good
     * with nothing to signal it. Held, it sits in the pending bucket where an unresolvable parent is
     * already accounted for. An element that was never at {@code from} is simply placed at {@code to}.
     */
    public boolean reparentElement(ElementRef from, ElementRef to, Map<String, Object> fields, SourceOrder order,
            Map<String, ChainPosition> positions) {
        Objects.requireNonNull(from, "from");
        Objects.requireNonNull(to, "to");
        Objects.requireNonNull(fields, "fields");
        Objects.requireNonNull(order, "order");
        return move(new NestElement(to, fields, order, positions, from));
    }

    /**
     * Carries one element from where it was to where its row now says it is. Both halves of an address can
     * change and either may change alone: the parent it hangs under, the key the document shows it by, or
     * both at once when a tree keys an embed by the same column its children point at.
     *
     * <p>The node is carried rather than rebuilt, which is the whole of "the subtree travels": what hangs
     * beneath is held by the node itself, and what points at it points at the node rather than at where it
     * sat. So nothing beneath has to be visited, and nothing beneath can be left behind.
     *
     * <p>An element that is not where the change says it was is simply placed where it now belongs. That
     * covers a replay of a move already applied and a source whose earlier row never reached this document,
     * and both want the same answer: the element ends up where the row says, once.
     */
    private boolean move(NestElement change) {
        ElementRef from = change.movedFrom();
        ElementRef to = change.ref();
        Map<String, Map<List<Object>, ElementNode>> source = containerFor(from);
        Map<List<Object>, ElementNode> slot = source == null ? null : source.get(from.field());
        ElementNode moved = slot == null ? null : slot.get(from.elementKey());
        if (slot == null || moved == null || moved.deleted()) {
            return place(change);
        }
        if (!wins(change.order(), moved.order())) {
            return false;
        }
        slot.remove(from.elementKey());
        // The name children reach a parent by is that parent's identity, so one given up may not go on
        // answering: a child naming it would be placed under a node that is no longer what the name says,
        // and the document would be wrong with every count in place. Removed only where it still points at
        // this node, since another may have taken the name over in the meantime.
        if (from.identity() != null && !from.identity().equals(to.identity())) {
            Map<Object, ElementNode> named = byIdentity.get(from.pathId());
            if (named != null) {
                named.remove(from.identity(), moved);
            }
        }
        moved.set(change.fields(), change.order(), change.positions());
        moved.replicaKey = change.selection();
        absorbed(change);
        Map<String, Map<List<Object>, ElementNode>> target = containerFor(to);
        if (target == null) {
            waiting.computeIfAbsent(new WaitingOn(to.parentPathId(), to.parentIdentity()), on -> new ArrayList<>())
                    .add(new Pending(change, moved));
            return true;
        }
        target.computeIfAbsent(to.field(), field -> new LinkedHashMap<>()).put(to.elementKey(), moved);
        if (to.identity() != null) {
            byIdentity.computeIfAbsent(to.pathId(), path -> new LinkedHashMap<>()).put(to.identity(), moved);
        }
        return true;
    }

    /**
     * Takes the element at {@code from} out of this document together with everything beneath it, and
     * hands back what hung there so another document can be given it.
     *
     * <p>What hangs beneath cannot travel as changes of its own. Those rows arrived long ago and nothing
     * will ever send them again — the source edited one row, the one that moved — so unless they are read
     * out of the document that has them they are simply lost, quietly, with nothing anywhere reporting it.
     *
     * <p><b>The element itself is not handed over.</b> It is the row the source did edit, so it arrives at
     * its new document as an ordinary change. Included here as well, two paths could place it and the two
     * would have to agree about which order won.
     *
     * <p>Handed over shallowest first, so whoever applies them places a parent before its children and
     * nothing is parked as waiting on the way in. Records of deletions travel like anything else: left
     * behind, a replay from beneath the frontier would put the row back in the document that gained the
     * element, where nothing would ever delete it again.
     *
     * <p>Positions are not carried. What each of those rows covered was accounted for by the document that
     * held them, and what keeps the frontier below a hand-over in flight is the hand-over itself being
     * counted as still held — not a second copy of every position in the subtree.
     */
    /**
     * Whether the element at {@code from} is here and still holds something beneath it. Asked before a move
     * is settled, because an element with nothing beneath it needs no hand-over at all and one with a
     * subtree cannot be taken out without one.
     */
    public boolean holdsSubtreeAt(ElementRef from) {
        Objects.requireNonNull(from, "from");
        Map<String, Map<List<Object>, ElementNode>> source = containerFor(from);
        Map<List<Object>, ElementNode> slot = source == null ? null : source.get(from.field());
        ElementNode held = slot == null ? null : slot.get(from.elementKey());
        return held != null && !held.children().isEmpty();
    }

    /**
     * The rows beneath {@code from}, without taking them out of this document.
     *
     * <p>Separate from taking them out because the two may not happen in the other order: a drain stores
     * every document it touched however it ended, so a document that gave up a subtree which then failed to
     * be published is stored without it, while the rows reached nowhere else. A replay does not bring them
     * back - it resumes above the change that moved them, so nothing looks for them again.
     */
    public List<NestElement> subtreeAt(ElementRef from) {
        Objects.requireNonNull(from, "from");
        ElementNode leaving = nodeAt(from);
        if (leaving == null) {
            return List.of();
        }
        List<NestElement> beneath = new ArrayList<>();
        collectBeneath(leaving, from.pathId(), identityOf(from.pathId(), leaving), beneath);
        return beneath;
    }

    public List<NestElement> detachSubtree(ElementRef from) {
        Objects.requireNonNull(from, "from");
        Map<List<Object>, ElementNode> slot = slotFor(from);
        ElementNode leaving = slot == null ? null : slot.get(from.elementKey());
        if (leaving == null) {
            return List.of();
        }
        List<NestElement> handedOver = subtreeAt(from);
        slot.remove(from.elementKey());
        forgetNames(leaving, from.pathId());
        return handedOver;
    }

    /** The elements one embed of one parent holds, or null where nothing addresses that place yet. */
    private Map<List<Object>, ElementNode> slotFor(ElementRef from) {
        Map<String, Map<List<Object>, ElementNode>> source = containerFor(from);
        return source == null ? null : source.get(from.field());
    }

    void checkLocalOwner(NestLocalKey guard, NestElement incoming, Map<String, Object> before) {
        if (guard == null || incoming.deletion()) return;
        var held = nodeAt(incoming.ref());
        if (held == null || held.deleted() || held.order().compareTo(incoming.order()) > 0) return;
        guard.requireSame(held.fields, before, incoming.fields());
    }

    private ElementNode nodeAt(ElementRef from) {
        Map<List<Object>, ElementNode> slot = slotFor(from);
        return slot == null ? null : slot.get(from.elementKey());
    }

    /**
     * Reads out everything this document holds and leaves it empty, handing back what hung here so the key
     * this row now carries can be given all of it.
     *
     * <p>The whole of it rather than a subtree, because the row the source edited is the <b>root</b>. The key
     * this document was filed under names a row the source no longer has, so nothing about this key will ever
     * be sent again — not the root row, and not one of the elements. An element directly under the root is in
     * exactly the same position as one four levels down, which is the one way this differs from
     * {@link #detachSubtree}: there the element that moved arrives on its own as an ordinary change and so is
     * left out, here there is no such row for any of them.
     *
     * <p>What was waiting for a parent that never arrived travels too. It is in this document's state and in
     * nothing else; left behind under a key that is about to be deleted it goes with the key, and nothing
     * anywhere reports that it went. Carried over, it simply goes on waiting under the new key.
     *
     * <p><b>Nothing is left held.</b> The positions of what has been taken in and not sent are dropped here
     * along with the rows they belonged to: they are somebody else's to account for now, and what keeps the
     * frontier below a move in flight is the move itself being counted as still held. Kept, they would leave
     * the deleted key un-droppable for the life of the job with every count reading healthy.
     */
    public List<NestElement> detachEverything() {
        List<NestElement> handedOver = new ArrayList<>();
        collectFrom(children, List.of(), null, handedOver);
        for (List<Pending> bucket : waiting.values()) {
            for (Pending pending : bucket) {
                NestElement held = pending.held();
                handedOver.add(new NestElement(held.ref(), held.fields(), held.order(), Map.of(), null, false, held.selection()));
                if (pending.node() != null) {
                    // A node moved to a parent that had not arrived is attached as it stands, so its own
                    // subtree is hanging off it and is here rather than in the tree above.
                    collectFrom(pending.node().children(), held.ref().pathId(), held.ref().identity(),
                            handedOver);
                }
            }
        }
        children.clear();
        byIdentity.clear();
        waiting.clear();
        heldElements.clear();
        return handedOver;
    }

    /**
     * Everything under one element, level by level so a parent is always listed before its children. Each
     * is rebuilt as the change that would put it back: where it hangs, the row it holds, and the order that
     * decides whether it still wins where it lands.
     */
    private void collectBeneath(ElementNode holder, List<String> holderPathId, Object holderIdentity,
            List<NestElement> into) {
        collectFrom(holder.children(), holderPathId, holderIdentity, into);
    }

    /**
     * The same, over a map of embeds rather than over the element holding them, so the root's own children
     * are read out by the one path that reads out anyone else's. The root differs only in having no element
     * above it: its path is empty and there is no identity for its children to name.
     */
    private void collectFrom(Map<String, Map<List<Object>, ElementNode>> embeds, List<String> holderPathId,
            Object holderIdentity, List<NestElement> into) {
        List<ElementNode> nodes = new ArrayList<>();
        List<List<String>> paths = new ArrayList<>();
        List<Object> identities = new ArrayList<>();
        for (Map.Entry<String, Map<List<Object>, ElementNode>> embed : embeds.entrySet()) {
            List<String> pathId = deeper(holderPathId, embed.getKey());
            for (Map.Entry<List<Object>, ElementNode> held : embed.getValue().entrySet()) {
                ElementNode node = held.getValue();
                if (node.replicaKey && node.image != null && node.image.isEmpty()) {
                    throw NestStateEncoding.unreadable("nest", "child-handover");
                }
                Object identity = identityOf(pathId, node);
                into.add(new NestElement(new ElementRef(pathId, holderIdentity, held.getKey(), identity),
                        node.fields, node.order(), Map.of(), null, false, node.replicaKey));
                nodes.add(node);
                paths.add(pathId);
                identities.add(identity);
            }
        }
        for (int i = 0; i < nodes.size(); i++) {
            collectBeneath(nodes.get(i), paths.get(i), identities.get(i), into);
        }
    }

    /** Which identity value names this node in its embed, or null where the embed has no children. */
    private Object identityOf(List<String> pathId, ElementNode node) {
        Map<Object, ElementNode> named = byIdentity.get(pathId);
        if (named == null) {
            return null;
        }
        for (Map.Entry<Object, ElementNode> entry : named.entrySet()) {
            if (entry.getValue() == node) {
                return entry.getKey();
            }
        }
        return null;
    }

    /**
     * Drops the names of a node and everything beneath it. Left behind, a name would go on answering for a
     * row this document no longer holds, and the next child to arrive would be filed under it: rendered by
     * nothing, waiting for nothing, reported by nobody.
     */
    private void forgetNames(ElementNode node, List<String> pathId) {
        Map<Object, ElementNode> named = byIdentity.get(pathId);
        if (named != null) {
            named.values().remove(node);
        }
        node.children().forEach((field, held) -> {
            List<String> deeper = deeper(pathId, field);
            held.values().forEach(child -> forgetNames(child, deeper));
        });
    }

    /**
     * The lowest position held per chain — the bound the durable frontier must stay below for everything
     * this assembly has taken in and not sent on: the elements waiting for an ancestor that has not
     * arrived, and whatever has been absorbed since the last document went out. Chains holding nothing do
     * not appear, and a chain's two halves are reported as they arrived: the order to compare on, the
     * token to persist.
     */
    public Map<String, ChainPosition> lowestHeldByChain() {
        Map<String, ChainPosition> lowest = new LinkedHashMap<>(fromRoot.lowest);
        for (NestElement held : heldElements) {
            lowest(lowest, held.positions());
        }
        for (List<Pending> bucket : waiting.values()) {
            for (Pending pending : bucket) {
                lowest(lowest, pending.held().positions());
            }
        }
        return lowest;
    }

    /**
     * What a document going out now covers, chain by chain: the highest position it has taken in and not
     * yet sent on. The highest and not the lowest, because the document carries every one of them — report
     * the lowest and the ones above it are reported by nobody and trailed for good.
     *
     * <p>Nothing here weighs what is still held beneath: a position covered is a candidate, and how far a
     * frontier may really go is decided by the bound combined across every instance, which is exactly what
     * everything still held keeps down. An element that has not found its ancestor is in no document and
     * so is covered by nothing.
     */
    public Map<String, ChainPosition> covered() {
        return covered(true);
    }

    // The old parent keeps the move in its output history. Only the arrival may commit it.
    Map<String, ChainPosition> committable() {
        return covered(false);
    }

    private Map<String, ChainPosition> covered(boolean includeHolds) {
        Map<String, ChainPosition> highest = new LinkedHashMap<>(fromRoot.highest);
        // Preserve the input hold as evidence for a nonfinal root, never as an outgoing checkpoint.
        if (includeHolds) highest(highest, fromRoot.lowest);
        for (NestElement held : heldElements) {
            if (includeHolds || !held.departure()) highest(highest, held.positions());
        }
        return highest;
    }

    /**
     * The lowest position per chain of everything a document going out now would carry. The mirror of
     * {@link #covered()}: that says what a send releases, this says what not sending yet has to keep the
     * frontier below - a document that has changed and is waiting to go out is a change that survives a
     * restart and that nothing will ever send again, since no further event is due for that root.
     *
     * <p><b>What is waiting for an ancestor is deliberately absent.</b> It travels to the store inside this
     * state and comes back out when its ancestor arrives, so something does finish it and the frontier may
     * pass it. Counting it here would pin the frontier on a foreign key pointing at a row that never
     * arrives, for as long as the job runs.
     */
    public Map<String, ChainPosition> lowestUnsentByChain() {
        Map<String, ChainPosition> lowest = new LinkedHashMap<>(fromRoot.lowest);
        for (NestElement held : heldElements) {
            lowest(lowest, held.positions());
        }
        return lowest;
    }

    /**
     * What the key row of a deleted root covers: the root's own change and nothing else. A key row carries
     * no element, so whatever was absorbed alongside the deletion has still been shown to nobody.
     */
    public Map<String, ChainPosition> coveredByADeletion() {
        return new LinkedHashMap<>(fromRoot.highest);
    }

    /** Only pending input positions travel with the root. Each child stays under its own foreign key. */
    List<NestElement> pendingRootMove() {
        var pending = new ArrayList<NestElement>();
        for (var held : heldElements) {
            if (!held.departure() && !held.positions().isEmpty()) {
                pending.add(new NestElement(held.ref(), Map.of(), held.order(), held.positions()));
            }
        }
        return pending;
    }

    void rootMoveHandedOver() {
        heldElements.clear();
    }

    /**
     * Records that a document carrying everything absorbed so far has gone downstream, releasing it. What
     * is still waiting for an ancestor was in no document and keeps holding the frontier back.
     */
    public void documentSent() {
        fromRoot.clear();
        heldElements.clear();
    }

    /**
     * Records that the key row of a deleted root has gone downstream. It releases the root's own change
     * alone — without this a root deleted and never seen again would pin its chain for as long as the job
     * runs, and with any more than this the elements it left behind would be reported as shown.
     */
    public void deletionSent() {
        fromRoot.clear();
    }

    /**
     * The document as it now stands, or empty while the root is absent. {@code slots} is the declared
     * shape of the embeds under the root, each carrying its own: it decides which field every embed
     * occupies and whether an absent one renders as an empty array or not at all.
     */
    public Optional<Map<String, Object>> render(List<EmbedSlot> slots) {
        return render(slots, Map.of());
    }

    /**
     * The document as it now stands, with the rows it points at filled in from {@code resolved} - what was
     * fetched for the identities {@link #referencesNeeded} asked for, by namespace.
     *
     * <p>A reference with nothing fetched for it renders no field at all, exactly as an object embed with
     * no element does. The two cases it covers want the same thing: a row that was deleted is gone from the
     * document rather than frozen at its last value, and a row that has not arrived yet is not shown as
     * absent data. Telling those apart is not this method's to do - it renders what it was handed.
     */
    public Optional<Map<String, Object>> render(List<EmbedSlot> slots,
            Map<String, Map<Object, Map<String, Object>>> resolved) {
        return render(slots, resolved, UNNAMED_ROOT);
    }

    /**
     * As above, naming the document {@code root} in a refusal a rollup field raises while it is rendered: an
     * overflow or a value of the wrong type is a fact about one document, and the author has to find it.
     */
    public Optional<Map<String, Object>> render(List<EmbedSlot> slots,
            Map<String, Map<Object, Map<String, Object>>> resolved, String root) {
        return render(slots, resolved, root, null);
    }

    /** As above, telling {@code foldTimer} how long each level's rollup fields took to fold, in nanoseconds. */
    public Optional<Map<String, Object>> render(List<EmbedSlot> slots,
            Map<String, Map<Object, Map<String, Object>>> resolved, String root,
            java.util.function.LongConsumer foldTimer) {
        Objects.requireNonNull(slots, "slots");
        Objects.requireNonNull(resolved, "resolved");
        if (!rootPresent) {
            return Optional.empty();
        }
        if (awaitingRootChange()) return Optional.empty();
        var rootRow = rootImage == null ? rootFields : rootImage;
        Map<String, Object> document = new LinkedHashMap<>(rootRow);
        this.foldTimer = foldTimer;
        try {
            renderInto(document, rootRow, children, slots,
                    new RenderContext(resolved, root, RollupLevel.ROOT, true));
        } finally {
            this.foldTimer = null;
        }
        return Optional.of(document);
    }

    /** Where the render in progress reports its folds; never part of the state. */
    private transient java.util.function.LongConsumer foldTimer;

    /** How a refusal names a document whose key the caller did not pass. */
    private static final String UNNAMED_ROOT = "(document)";

    /** The level a rollup field lands on, as a refusal names it. */
    private record RollupLevel(String name) {
        static final RollupLevel ROOT = new RollupLevel("$root");
    }

    /** Immutable per-level context carried through one render pass; never serialized in state. */
    private record RenderContext(
            Map<String, Map<Object, Map<String, Object>>> resolved,
            String root,
            RollupLevel level,
            boolean rememberTopLevelFlatFields) {

        RenderContext child(String diagnosticPath) {
            return new RenderContext(resolved, root, new RollupLevel(diagnosticPath), false);
        }
    }

    /**
     * The embeds this tree declares that {@code rendered} carries no field for - what the document had to
     * say about them is that they are not there.
     *
     * <p><b>Rendering no field and having no such embed are the same document, and a target cannot tell
     * them apart.</b> Every write into a keyed target applies a document by setting the fields in it, so a
     * field that stops being rendered is left standing in the target at its last value for as long as the
     * document lives - and nothing reports it, because the write succeeds and the document that arrived is
     * right. Measured on a live stack: a document went on naming a deleted row for fifteen minutes and
     * through a restart, while the document the engine emitted had not named it since the deletion.
     *
     * <p><b>Only the top level, and that is the whole rule rather than a simplification.</b> An embed
     * nested inside another is written as part of whatever holds it - that container is a field of this
     * document and is set whole - so naming it would be naming a field no target keeps separately. What
     * cannot be reached that way is exactly a top-level field that has gone, which is this.
     *
     * <p>An embed that has never rendered is named too, and harmlessly: a target asked to drop what it does
     * not have drops nothing. Telling "gone" from "never here" would need a memory of what was last sent,
     * which is a second copy of every document to save nothing.
     */
    public Set<String> embedsNotRendered(List<EmbedSlot> slots, Map<String, Object> rendered) {
        Objects.requireNonNull(slots, "slots");
        Objects.requireNonNull(rendered, "rendered");
        Set<String> absent = new LinkedHashSet<>();
        for (EmbedSlot slot : slots) {
            if (slot.as() == EmbedAs.FLAT) {
                for (String field : flatFields().getOrDefault(slot.diagnosticPath(), Set.of())) {
                    if (!rendered.containsKey(field)) {
                        absent.add(field);
                    }
                }
            } else if (slot.path() != null && !rendered.containsKey(slot.path())) {
                // A rollup level renders no path of its own, and its fields are written even when null.
                absent.add(slot.path());
            }
        }
        return absent;
    }

    /**
     * Which rows this document would have to be handed to render, by the namespace each is kept in. It is
     * asked before rendering rather than during it, so that a document naming two hundred rows is one reach
     * for two hundred keys instead of two hundred reaches - and so that the depth they sit at costs
     * nothing, every level's references landing in the same request as the root's.
     *
     * <p>A reference whose columns are null on the row carrying it asks for nothing. There is no row that
     * answers to a key of nulls, and asking would spend a lookup to be told so.
     */
    public Map<String, Set<List<Object>>> referencesNeeded(List<EmbedSlot> slots) {
        return referencesNeeded(slots, false, Set.of(), true);
    }

    private Map<String, Set<List<Object>>> referencesNeeded(List<EmbedSlot> slots, boolean allowMissingObjects,
            Set<String> completedObjectLookups, boolean forLookup) {
        Objects.requireNonNull(slots, "slots");
        Map<String, Set<List<Object>>> needed = new LinkedHashMap<>();
        if (rootPresent) {
            collectReferences(rootFields, children, slots, needed, allowMissingObjects, completedObjectLookups,
                    forLookup);
        }
        return needed;
    }

    /**
     * Whether this document names a row nothing has been heard about yet, in which case it is not shown at
     * all until that row turns up.
     *
     * <p>An order whose customer has not arrived renders as an order with no customer - a document the
     * source never had. The version after it is right, so nothing stays wrong; what is wrong is that a sink
     * has already passed the first one on, and two tables read at once routinely arrive in this order for
     * no reason but one of them being slower to start.
     *
     * <p><b>Deleted is not "not heard about", and that is the whole of the distinction.</b> The row that was
     * deleted left an empty entry behind, so it answers here as present and the document goes out without
     * the field. Reading absence alone would hold such a document for ever, waiting on an arrival that has
     * already happened.
     *
     * <p>Nothing here ends the wait on a clock. A live wait ends with the row arriving - which reaches this
     * document because the row pointing at it was recorded against it when it came through, whether or not
     * the row it named existed yet. Normal input completion can also settle a missing object reference.
     */
    public boolean waitsForARowItPointsAt(List<EmbedSlot> slots,
            Map<String, Map<Object, Map<String, Object>>> resolved) {
        return waitsForARowItPointsAt(slots, resolved, false);
    }

    /** Finished inputs cannot supply a missing object, but do not settle other reference shapes. */
    boolean waitsForARowItPointsAt(List<EmbedSlot> slots,
            Map<String, Map<Object, Map<String, Object>>> resolved, boolean allowMissingObjects) {
        return waitsForARowItPointsAt(slots, resolved, allowMissingObjects, Set.of());
    }

    boolean waitsForARowItPointsAt(List<EmbedSlot> slots,
            Map<String, Map<Object, Map<String, Object>>> resolved, boolean allowMissingObjects,
            Set<String> completedObjectLookups) {
        Objects.requireNonNull(slots, "slots");
        Objects.requireNonNull(resolved, "resolved");
        for (Map.Entry<String, Set<List<Object>>> named :
                referencesNeeded(slots, allowMissingObjects, completedObjectLookups, false).entrySet()) {
            Map<Object, Map<String, Object>> rows = resolved.getOrDefault(named.getKey(), Map.of());
            for (List<Object> key : named.getValue()) {
                if (!rows.containsKey(key)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static void collectReferences(Map<String, Object> fields,
            Map<String, Map<List<Object>, ElementNode>> held, List<EmbedSlot> slots,
            Map<String, Set<List<Object>>> needed, boolean allowMissingObjects, Set<String> completedObjectLookups,
            boolean forLookup) {
        for (EmbedSlot slot : slots) {
            if (slot.isReference()) {
                collectReferenceSlot(fields, slot, needed, allowMissingObjects, completedObjectLookups, forLookup);
                continue;
            }
            collectChildReferences(fields, held.get(slot.stateField()), slot, needed, allowMissingObjects,
                    completedObjectLookups, forLookup);
        }
    }

    private static void collectReferenceSlot(Map<String, Object> fields, EmbedSlot slot,
            Map<String, Set<List<Object>>> needed, boolean allowMissingObjects, Set<String> completedObjectLookups,
            boolean forLookup) {
        // An alternative settles the way an object does, whatever the slot's shape: a document whose
        // first choice is absent renders its second, and its first choice turning up later redraws it.
        // Waiting for ever on every alternative instead would hold back each document whose row is
        // named by only one of them, which is every document an author writes alternatives for.
        boolean settles = slot.as() == EmbedAs.OBJECT || slot.hasAlternatives();
        for (EmbedSlot.Reference reference : slot.references()) {
            if (settles && (allowMissingObjects || completedObjectLookups.contains(reference.lookupMap()))) {
                continue;
            }
            List<Object> key = NestKeys.valuesOf(fields, reference.referenceFields(), reference.lookupMap());
            if (!key.contains(null)) {
                if (forLookup) {
                    NestKeys.requireStateKey(key, reference.referenceFields(), reference.lookupMap(),
                            reference.lookupMap(), "reference link");
                }
                needed.computeIfAbsent(reference.lookupMap(), namespace -> new LinkedHashSet<>()).add(key);
            }
        }
    }

    private static void collectChildReferences(Map<String, Object> fields,
            Map<List<Object>, ElementNode> elements, EmbedSlot slot,
            Map<String, Set<List<Object>>> needed, boolean allowMissingObjects, Set<String> completedObjectLookups,
            boolean forLookup) {
        if (elements == null) {
            return;
        }
        for (ElementNode element : elements.values()) {
            if (element.visible() && NestKeys.matchesPredicates(element.fields(), fields, slot.matchPredicates())) {
                collectReferences(element.fields(), element.children(), slot.children(), needed,
                        allowMissingObjects, completedObjectLookups, forLookup);
            }
        }
    }

    /** A first filing can be news after a missing object was emitted, including after a restart. */
    boolean mayNeedReferenceUpdate() {
        return rootPresent && (missingObjectReferences == null || !fromRoot.lowest.isEmpty()
                || !heldElements.isEmpty() || !missingObjectReferences.isEmpty());
    }

    boolean needsReferenceUpdate(List<EmbedSlot> slots,
            Map<String, Map<Object, Map<String, Object>>> resolved) {
        if (!rootPresent) {
            return false;
        }
        if (missingObjectReferences == null || !fromRoot.lowest.isEmpty() || !heldElements.isEmpty()) {
            return true;
        }
        Set<MissingObjectReference> missing = new LinkedHashSet<>();
        collectObjectReferences(rootFields, children, slots, List.of(), missing, resolved);
        return !missingObjectReferences.equals(missing);
    }

    /** Retargeting and subtree edits must not retain responsibility for identities no longer named. */
    void reconcileMissingObjects(List<EmbedSlot> slots) {
        if (missingObjectReferences != null && !missingObjectReferences.isEmpty()) {
            Set<MissingObjectReference> named = new LinkedHashSet<>();
            if (rootPresent) {
                collectObjectReferences(rootFields, children, slots, List.of(), named, null);
            }
            missingObjectReferences.retainAll(named);
        }
    }

    /** Written with the same root state as its emission; no copy of a referenced row is retained. */
    void rememberMissingObjects(List<EmbedSlot> slots,
            Map<String, Map<Object, Map<String, Object>>> resolved) {
        Set<MissingObjectReference> missing = new LinkedHashSet<>();
        if (rootPresent) {
            collectObjectReferences(rootFields, children, slots, List.of(), missing, resolved);
        }
        missingObjectReferences = missing;
    }

    boolean waitsForObjectSnapshot(List<EmbedSlot> slots,
            Map<String, Map<Object, Map<String, Object>>> resolved, Set<String> incompleteLookups) {
        Set<MissingObjectReference> missing = new LinkedHashSet<>();
        if (rootPresent) {
            collectObjectReferences(rootFields, children, slots, List.of(), missing, resolved);
        }
        return missing.stream().anyMatch(ref -> incompleteLookups.contains(ref.namespace()));
    }

    private static void collectObjectReferences(Map<String, Object> fields,
            Map<String, Map<List<Object>, ElementNode>> held, List<EmbedSlot> slots, List<String> parentPath,
            Set<MissingObjectReference> into, Map<String, Map<Object, Map<String, Object>>> resolved) {
        for (EmbedSlot slot : slots) {
            List<String> path = new ArrayList<>(parentPath);
            path.add(slot.stateField());
            if (slot.isReference()) {
                collectObjectReferenceSlot(fields, slot, path, into, resolved);
                continue;
            }
            for (ElementNode element : held.getOrDefault(slot.stateField(), Map.of()).values()) {
                if (element.visible()
                        && NestKeys.matchesPredicates(element.fields(), fields, slot.matchPredicates())) {
                    collectObjectReferences(element.fields(), element.children(), slot.children(), path, into, resolved);
                }
            }
        }
    }

    private static void collectObjectReferenceSlot(Map<String, Object> fields, EmbedSlot slot,
            List<String> path, Set<MissingObjectReference> into,
            Map<String, Map<Object, Map<String, Object>>> resolved) {
        if (slot.as() != EmbedAs.OBJECT && !slot.hasAlternatives()) {
            return;
        }
        for (EmbedSlot.Reference reference : slot.references()) {
            List<Object> key = NestKeys.valuesOf(fields, reference.referenceFields(), reference.lookupMap());
            if (!key.contains(null) && (resolved == null
                    || !resolved.getOrDefault(reference.lookupMap(), Map.of()).containsKey(key))) {
                into.add(new MissingObjectReference(path, reference.lookupMap(), key));
            }
        }
    }

    private boolean mutate(NestElement change) {
        if (change.departure()) {
            return depart(change);
        }
        return change.moves() ? move(change) : place(change);
    }

    /**
     * Takes out an element whose row now hangs from a parent this document does not hold. Nothing is left
     * where it was: the element is not deleted, it is somewhere else, and a record of a deletion here would
     * answer a question about this document that the source answers differently.
     *
     * <p><b>An element still holding a subtree is left exactly where it is.</b> Carrying it across means
     * handing the whole subtree to the document that gains it, and until there is somewhere to hand it
     * through, taking the element out here would drop rows that nothing will ever resend - invisibly, since
     * they were never going to be reported by anything. A stale copy is a document that disagrees with its
     * source and can be seen to; rows gone are not. So the weaker failure is chosen deliberately, and the
     * choice lives here rather than at the level that noticed the move, which cannot know what hangs
     * beneath.
     */
    private boolean depart(NestElement change) {
        ElementRef from = change.movedFrom();
        Map<String, Map<List<Object>, ElementNode>> source = containerFor(from);
        Map<List<Object>, ElementNode> slot = source == null ? null : source.get(from.field());
        ElementNode leaving = slot == null ? null : slot.get(from.elementKey());
        if (leaving == null || leaving.deleted() || !wins(change.order(), leaving.order())) {
            return false;
        }
        if (!leaving.children().isEmpty()) {
            return false;
        }
        slot.remove(from.elementKey());
        Map<Object, ElementNode> named = byIdentity.get(from.pathId());
        if (named != null) {
            named.values().remove(leaving);
        }
        absorbed(change);
        return true;
    }

    void departTrackedLeaf(NestElement change) {
        departTrackedLeaf(change.movedFrom(), change);
    }

    boolean takeTrackedLeaf(NestElement change) {
        LeafDeparture departure = leafDepartures == null ? null : leafDepartures.get(change.ref());
        if (departure == null || wins(change.order(), departure.order())) {
            boolean accepted = take(change);
            if (accepted && change.moves()) {
                // A root handover may still carry an older row for the slot this rekey vacated.
                recordLeafDeparture(change.movedFrom(), change);
            }
            return accepted;
        }
        // A later move already vacated the destination of this rekey. The rekey still empties its
        // old slot, with its own order so a subsequent reuse of that slot remains valid.
        return change.moves() && departTrackedLeaf(change.movedFrom(), change);
    }

    private LeafDeparture recordLeafDeparture(ElementRef slot, NestElement change) {
        if (leafDepartures == null) leafDepartures = new LinkedHashMap<>();
        LeafDeparture previous = leafDepartures.get(slot);
        if (previous == null || wins(change.order(), previous.order())) {
            Map<String, SourceOrder> covered = new LinkedHashMap<>();
            change.positions().forEach((chain, position) -> covered.put(chain, position.order()));
            leafDepartures.put(slot, new LeafDeparture(change.order(), covered));
        }
        return previous;
    }

    private boolean departTrackedLeaf(ElementRef slot, NestElement change) {
        LeafDeparture previous = recordLeafDeparture(slot, change);
        Map<List<Object>, ElementNode> elements = children.get(slot.field());
        ElementNode prior = elements == null ? null : elements.get(slot.elementKey());
        boolean removed = prior != null && !prior.deleted() && wins(change.order(), prior.order());
        if (removed) {
            elements.remove(slot.elementKey());
            if (elements.isEmpty()) children.remove(slot.field());
            if (!rootPresent) {
                // There is no document to send. These older versions of the slot are now superseded.
                heldElements.removeIf(held -> held.ref().equals(slot) && wins(change.order(), held.order()));
            }
        }
        if (rootPresent && (removed || previous != null && change.order().equals(previous.order()))) {
            // A replay of the recorded removal may still owe the target its replacement document.
            absorbed(change);
        }
        return removed;
    }

    int leafDepartureCount() {
        return leafDepartures == null ? 0 : leafDepartures.size();
    }

    boolean forgetLeafDeparturesBelow(ReplayFloor floor) {
        if (leafDepartures == null || !leafDepartures.values().removeIf(departure -> below(departure.covered(), floor))) {
            return false;
        }
        if (leafDepartures.isEmpty()) leafDepartures = null;
        return true;
    }

    boolean neverHeldARootOrAnyChildren() {
        return rootOrder == null && children.isEmpty() && !holdsAnything();
    }

    private boolean place(NestElement change) {
        ElementRef ref = change.ref();
        Map<String, Object> fields = change.fields();
        SourceOrder order = change.order();
        Map<String, Map<List<Object>, ElementNode>> container = containerFor(ref);
        if (container == null) {
            // Not recorded among what the document absorbed: what waits keeps its own position and is
            // reported from there, and it goes on being reported after a document has released the rest.
            waiting.computeIfAbsent(new WaitingOn(ref.parentPathId(), ref.parentIdentity()), on -> new ArrayList<>())
                    .add(new Pending(change, null));
            return true;
        }
        Map<List<Object>, ElementNode> slot = container.computeIfAbsent(ref.field(), field -> new LinkedHashMap<>());
        ElementNode held = slot.get(ref.elementKey());
        if (held != null) {
            if (!wins(order, held.order())) {
                return false;
            }
            held.set(fields, order, change.positions());
            held.replicaKey = change.selection();
            absorbed(change);
            return true;
        }
        ElementNode element = new ElementNode(fields, order, change.positions());
        element.replicaKey = change.selection();
        slot.put(ref.elementKey(), element);
        absorbed(change);
        if (ref.identity() != null) {
            byIdentity.computeIfAbsent(ref.pathId(), path -> new LinkedHashMap<>()).put(ref.identity(), element);
            release(ref.pathId(), ref.identity());
        }
        return true;
    }

    /**
     * How many elements this document holds, at every depth. It is the quantity a per-document limit is
     * about: a document is assembled whole, so what it holds is what has to be in memory at once, and an
     * element four levels down occupies that as much as one hanging off the root.
     *
     * <p>Deleted elements are not held and are not counted. What is left where one was is a record that it
     * was deleted, kept only until a replay can no longer bring it back; counting those would tie the width
     * of a document to how far behind the replay window is, which is neither a property of the data nor
     * something whoever set a limit can see.
     *
     * <p>Nor is what is waiting on a parent that has not arrived: it is not in the document, it is not
     * rendered, and it is counted by {@link #pending()} instead, which is what the limit on waiting reads.
     */
    public long elements() {
        return countIn(children);
    }

    /**
     * How many deleted elements this document is keeping the record of, at every depth. It is the quantity a
     * limit on records of deletion is about, and neither of the other two counts reaches it: what is deleted
     * renders as nothing, so {@link #elements()} does not count it, and it waits for nothing, so {@link
     * #pending()} does not either. A document can hold a million of these while both of those read small.
     *
     * <p>What makes it worth counting at all is that it does not follow the shape of the data. A record of
     * deletion is kept until a replay can no longer undo it, so how many there are follows how far behind the
     * durable frontier is — and a frontier that has stopped moving is a document that grows without bound.
     */
    public long tombstones() {
        return deletionsIn(children);
    }

    /** Logical root payload retained even when an embed shadows a raw field in the rendered document. */
    long rootPayloadBytes() {
        return io.tapstate.core.event.PayloadBytes.ofRow(rootFields);
    }

    /**
     * Drops the records of deletion that no replay can reach any more, and says how many went. A record is
     * kept until every position the deletion covered sits strictly below where its chain would resume: at the
     * floor is delivered again, and below it never is.
     *
     * <p>Every way of not knowing keeps the record. A chain whose floor cannot be read, and a deletion that
     * arrived carrying no position at all, both leave nothing to weigh — and being wrong in this direction
     * costs one entry until the next sweep, while being wrong in the other is a row the source deleted coming
     * back at the next restart with nothing anywhere reporting it.
     *
     * <p><b>A record still holding a subtree is kept whatever the floor says</b>, and the sweep works upwards
     * so that a subtree of deletions collapses from the bottom. What hangs beneath a deleted element is kept
     * on purpose — nothing will ever resend those rows — so dropping the element they hang from would take
     * them with it. This is also the whole of "nothing is waiting on it": a child arriving under a deleted
     * parent is filed beneath it rather than parked anywhere else, so anything that could be waiting is
     * already part of the subtree this refuses to drop.
     */
    public long forgetDeletionsBelow(ReplayFloor floor) {
        Objects.requireNonNull(floor, "floor");
        long forgotten = forgetIn(children, List.of(), floor);
        byIdentity.values().removeIf(Map::isEmpty);
        return forgotten;
    }

    /**
     * Sweeps one embed's elements and everything beneath them, dropping what may go. Children are swept
     * before the element holding them is weighed, which is what lets a whole subtree of deletions go in one
     * pass rather than one level per sweep.
     */
    private long forgetIn(Map<String, Map<List<Object>, ElementNode>> nodes, List<String> path,
            ReplayFloor floor) {
        long forgotten = 0;
        for (Map.Entry<String, Map<List<Object>, ElementNode>> embed : nodes.entrySet()) {
            List<String> pathId = deeper(path, embed.getKey());
            Map<Object, ElementNode> named = byIdentity.get(pathId);
            Iterator<ElementNode> elements = embed.getValue().values().iterator();
            while (elements.hasNext()) {
                ElementNode element = elements.next();
                forgotten += forgetIn(element.children(), pathId, floor);
                if (forgettable(element, floor)) {
                    elements.remove();
                    // Out of everything that names it, not just out of the embed it was rendered from. Left
                    // behind, the name would go on answering, and the next child to arrive would be filed
                    // under a row that is no longer part of this document: rendered by nothing, waiting for
                    // nothing, reported by nobody.
                    if (named != null) {
                        named.values().remove(element);
                    }
                    forgotten++;
                }
            }
        }
        nodes.values().removeIf(Map::isEmpty);
        return forgotten;
    }

    /** Whether this element is a record of a deletion that nothing can undo any longer — see above. */
    private static boolean forgettable(ElementNode element, ReplayFloor floor) {
        if (!element.deleted() || !element.children().isEmpty()) {
            return false;
        }
        return below(element.deletedAt(), floor);
    }

    private static boolean below(Map<String, SourceOrder> covered, ReplayFloor floor) {
        if (covered.isEmpty()) {
            return false;
        }
        for (Map.Entry<String, SourceOrder> position : covered.entrySet()) {
            Optional<SourceOrder> resumesAt = floor.of(position.getKey());
            if (resumesAt.isEmpty() || position.getValue().compareTo(resumesAt.get()) >= 0) {
                return false;
            }
        }
        return true;
    }

    private static List<String> deeper(List<String> path, String field) {
        List<String> below = new ArrayList<>(path);
        below.add(field);
        return List.copyOf(below);
    }

    private static long deletionsIn(Map<String, Map<List<Object>, ElementNode>> nodes) {
        long kept = 0;
        for (Map<List<Object>, ElementNode> slot : nodes.values()) {
            for (ElementNode element : slot.values()) {
                if (element.deleted()) {
                    kept++;
                }
                kept += deletionsIn(element.children());
            }
        }
        return kept;
    }

    private static long countIn(Map<String, Map<List<Object>, ElementNode>> nodes) {
        long held = 0;
        for (Map<List<Object>, ElementNode> slot : nodes.values()) {
            for (ElementNode element : slot.values()) {
                if (!element.deleted()) {
                    held++;
                }
                held += countIn(element.children());
            }
        }
        return held;
    }

    /** Applies whatever was waiting for the element just added, which may in turn release its own children. */
    private void release(List<String> pathId, Object identity) {
        List<Pending> held = waiting.remove(new WaitingOn(pathId, identity));
        if (held == null) {
            return;
        }
        for (Pending pending : held) {
            NestElement change = pending.held();
            if (pending.node() == null) {
                mutate(change);
            } else {
                ElementRef ref = change.ref();
                // Released only from the parent that just arrived, so its embed is there by construction;
                // if it were not, attaching would lose the node and its subtree with no error anywhere.
                Map<String, Map<List<Object>, ElementNode>> parent = Objects.requireNonNull(
                        containerFor(ref), "a held child is released only once its parent is present");
                parent.computeIfAbsent(ref.field(), field -> new LinkedHashMap<>())
                        .put(ref.elementKey(), pending.node());
                // Off the waiting bucket and into the tree, which is not the same as out of here: until a
                // document carries it away it is as unsent as it was while it waited.
                absorbed(change);
                // And it takes up its name here like any element placed directly, letting go of whatever
                // was waiting on it. A move may change the name children reach it by, and one arriving this
                // way without taking it up leaves its descendants waiting for the rest of the run - in this
                // document's state, in no rendered document, and reported by nothing.
                if (ref.identity() != null) {
                    byIdentity.computeIfAbsent(ref.pathId(), path -> new LinkedHashMap<>())
                            .put(ref.identity(), pending.node());
                    release(ref.pathId(), ref.identity());
                }
            }
        }
    }

    /** Takes note of a change taken in, so the frontier is kept below it until a document carries it out. */
    private void absorbed(NestElement change) {
        heldElements.add(change);
    }

    private static void lowest(Map<String, ChainPosition> into, Map<String, ChainPosition> positions) {
        positions.forEach((chain, position) -> into.merge(chain, position,
                (kept, candidate) -> candidate.order().compareTo(kept.order()) < 0 ? candidate : kept));
    }

    private static void highest(Map<String, ChainPosition> into, Map<String, ChainPosition> positions) {
        positions.forEach((chain, position) -> into.merge(chain, position,
                (kept, candidate) -> candidate.order().compareTo(kept.order()) > 0 ? candidate : kept));
    }

    /**
     * What the root row has contributed since the last thing carrying it went out, from both ends: the
     * lowest is what the frontier must stay below while it is still here, the highest is what goes out with
     * it. Both are positions that really arrived — a frontier is persisted with the token that came with the
     * order, so a value made up between two of them could never be written down.
     *
     * <p>Merged rather than kept one by one, unlike the elements: nothing ever stops holding for a root row
     * on its own, because the root is the one thing a document cannot be assembled without.
     */
    private static final class Absorbed implements Serializable {

        /** Said rather than derived, for the reason the assembly holding this gives. */
        private static final long serialVersionUID = 1L;

        private final Map<String, ChainPosition> lowest = new LinkedHashMap<>();
        private final Map<String, ChainPosition> highest = new LinkedHashMap<>();

        void add(Map<String, ChainPosition> positions) {
            RootAssembly.lowest(lowest, positions);
            RootAssembly.highest(highest, positions);
        }

        void clear() {
            lowest.clear();
            highest.clear();
        }
    }

    /** Where {@code ref}'s embed lives, or null while the parent row it names has not arrived. */
    private Map<String, Map<List<Object>, ElementNode>> containerFor(ElementRef ref) {
        List<String> parentPath = ref.parentPathId();
        if (parentPath.isEmpty()) {
            return children;
        }
        ElementNode parent = byIdentity.getOrDefault(parentPath, Map.of()).get(ref.parentIdentity());
        return parent == null ? null : parent.children();
    }

    private void renderInto(Map<String, Object> document, Map<String, Object> parentFields,
            Map<String, Map<List<Object>, ElementNode>> held, List<EmbedSlot> slots, RenderContext context) {
        if (slots.isEmpty()) return;
        Map<String, String> occupied = needsOccupancyTracking(slots) ? initOccupied(document) : null;
        for (EmbedSlot slot : slots) {
            if (slot.as() != EmbedAs.FLAT) {
                renderNonFlatSlot(document, parentFields, held, slot, context, occupied);
            }
        }
        for (EmbedSlot slot : slots) {
            if (slot.as() == EmbedAs.FLAT) {
                renderFlatSlot(document, parentFields, held, slot, context, occupied);
            }
        }
    }

    private static boolean needsOccupancyTracking(List<EmbedSlot> slots) {
        for (EmbedSlot slot : slots) {
            if (slot.as() == EmbedAs.FLAT || slot.as() == EmbedAs.ROLLUP || !slot.rollups().isEmpty()) {
                return true;
            }
        }
        return false;
    }

    private static Map<String, String> initOccupied(Map<String, Object> document) {
        Map<String, String> occupied = new LinkedHashMap<>();
        for (String field : document.keySet()) {
            occupied.put(field, "the parent row");
        }
        return occupied;
    }

    private void renderNonFlatSlot(Map<String, Object> document, Map<String, Object> parentFields,
            Map<String, Map<List<Object>, ElementNode>> held, EmbedSlot slot, RenderContext context,
            Map<String, String> occupied) {
        if (occupied != null && slot.path() != null) {
            occupied.putIfAbsent(slot.path(), slot.diagnosticPath());
        }
        if (slot.isReference()) {
            renderReferenceSlot(document, parentFields, slot, context, occupied);
            return;
        }
        renderGatheredSlot(document, parentFields, held.get(slot.stateField()), slot, context, occupied);
    }

    private void renderReferenceSlot(Map<String, Object> document, Map<String, Object> parentFields,
            EmbedSlot slot, RenderContext context, Map<String, String> occupied) {
        Map<String, Object> row = pointedAt(parentFields, slot, context.resolved());
        boolean live = row != null;
        if (!slot.rollups().isEmpty()) {
            List<RollupElement> elements = List.of();
            if (live) {
                @SuppressWarnings("unchecked")
                var plain = (Map<String, Object>) ConvertedValue.unwrap(row);
                elements = List.of(new RollupElement(NestKeys.valuesOf(parentFields, slot.referenceFields()),
                        row, plain, Set.of()));
            }
            writeRollups(document, slot, elements, context.root(), context.level(), occupied);
        }
        switch (slot.as()) {
            case ARRAY -> {
                List<Map<String, Object>> pointedAt = new ArrayList<>();
                if (live) {
                    pointedAt.add(new LinkedHashMap<>(row));
                }
                document.put(slot.path(), pointedAt);
            }
            case OBJECT -> {
                if (live) {
                    document.put(slot.path(), new LinkedHashMap<>(row));
                }
            }
            case FLAT -> throw new IllegalStateException("flat slots are rendered in the flat pass");
            case ROLLUP -> { /* Only the aggregate fields are visible. */ }
        }
    }

    private void renderGatheredSlot(Map<String, Object> document, Map<String, Object> parentFields,
            Map<List<Object>, ElementNode> elements, EmbedSlot slot, RenderContext context,
            Map<String, String> occupied) {
        switch (slot.as()) {
            case ARRAY -> renderGatheredArray(document, parentFields, elements, slot, context, occupied);
            case ROLLUP -> writeRollups(document, slot, liveElementsOf(elements, parentFields, slot, context),
                    context.root(), context.level(), occupied);
            case OBJECT -> onlyLive(elements, parentFields, slot)
                    .ifPresent(element -> document.put(slot.path(), renderOne(element, slot, context)));
            case FLAT -> throw new IllegalStateException("flat slots are rendered in the flat pass");
        }
    }

    private void renderGatheredArray(Map<String, Object> document, Map<String, Object> parentFields,
            Map<List<Object>, ElementNode> elements, EmbedSlot slot, RenderContext context,
            Map<String, String> occupied) {
        if (slot.rollups().isEmpty()) {
            document.put(slot.path(), liveOf(elements, parentFields, slot, context));
            return;
        }
        List<RollupElement> live = liveElementsOf(elements, parentFields, slot, context);
        List<Map<String, Object>> rendered = new ArrayList<>(live.size());
        for (RollupElement element : live) {
            rendered.add(element.rendered());
        }
        document.put(slot.path(), rendered);
        writeRollups(document, slot, live, context.root(), context.level(), occupied);
    }

    private void renderFlatSlot(Map<String, Object> document, Map<String, Object> parentFields,
            Map<String, Map<List<Object>, ElementNode>> held, EmbedSlot slot, RenderContext context,
            Map<String, String> occupied) {
        Map<String, Object> flat = null;
        if (slot.isReference()) {
            Map<String, Object> row = pointedAt(parentFields, slot, context.resolved());
            if (row != null) {
                flat = new LinkedHashMap<>(row);
            }
        } else {
            Optional<ElementNode> only = onlyLive(held.get(slot.stateField()), parentFields, slot);
            if (only.isPresent()) {
                flat = renderOne(only.get(), slot, context);
            }
        }
        if (flat != null) {
            mergeFlat(document, flat, slot, occupied, context.rememberTopLevelFlatFields());
        }
    }

    /**
     * The live row a referenced slot shows, or null where it shows none: the first of its references, in the
     * order they were declared, whose row is filed, not deleted, and satisfies every extra equality
     * predicate against the pointing parent row.
     */
    private static Map<String, Object> pointedAt(Map<String, Object> fields, EmbedSlot slot,
            Map<String, Map<Object, Map<String, Object>>> resolved) {
        for (EmbedSlot.Reference reference : slot.references()) {
            List<Object> key = NestKeys.valuesOf(fields, reference.referenceFields(), reference.lookupMap());
            Map<String, Object> row = resolved.getOrDefault(reference.lookupMap(), Map.of()).get(key);
            if (row != null && !row.isEmpty()
                    && NestKeys.matchesPredicates(row, fields, slot.matchPredicates())) {
                return row;
            }
        }
        return null;
    }

    private Map<String, Object> renderOne(ElementNode element, EmbedSlot slot, RenderContext context) {
        var childSlots = slot.children();
        if (childSlots.isEmpty()) return new LinkedHashMap<>(element.fields());
        var rendered = LinkedHashMap.<String, Object>newLinkedHashMap(element.fields().size() + childSlots.size());
        rendered.putAll(element.fields());
        renderInto(rendered, element.fields(), element.children(), childSlots,
                context.child(slot.diagnosticPath()));
        return rendered;
    }

    private List<Map<String, Object>> liveOf(Map<List<Object>, ElementNode> elements,
            Map<String, Object> parentFields, EmbedSlot slot, RenderContext context) {
        // The state may include tombstones, so limit how much space we reserve speculatively.
        List<Map<String, Object>> live = elements == null ? new ArrayList<>()
                : new ArrayList<>(Math.min(elements.size(), 64));
        if (elements != null) {
            for (ElementNode element : elements.values()) {
                if (element.visible()
                        && NestKeys.matchesPredicates(element.fields(), parentFields, slot.matchPredicates())) {
                    live.add(renderOne(element, slot, context));
                }
            }
        }
        return live;
    }

    /**
     * The live elements of a level a rollup folds over: each matching element rendered exactly as the array
     * would show it - references resolved, its own levels' rollups written - with its key and the references
     * it names that rendered absent. A reference that names nothing (its own key and every alternative's all
     * null) is not missing; it was never there.
     */
    private List<RollupElement> liveElementsOf(Map<List<Object>, ElementNode> elements,
            Map<String, Object> parentFields, EmbedSlot slot, RenderContext context) {
        List<RollupElement> live = new ArrayList<>();
        if (elements == null) {
            return live;
        }
        for (Map.Entry<List<Object>, ElementNode> entry : elements.entrySet()) {
            ElementNode element = entry.getValue();
            if (!element.visible()
                    || !NestKeys.matchesPredicates(element.fields(), parentFields, slot.matchPredicates())) {
                continue;
            }
            Map<String, Object> rendered = renderOne(element, slot, context);
            Set<String> missing = missingReferencesOf(element.fields(), rendered, slot.children());
            // A value a connector converted travels in a carrier, which orders and adds as nothing at all: a
            // rollup reads the value inside, while the array keeps the carrier the target is owed.
            @SuppressWarnings("unchecked")
            Map<String, Object> plain = (Map<String, Object>) ConvertedValue.unwrap(rendered);
            live.add(new RollupElement(entry.getKey(), rendered, plain, missing));
        }
        return live;
    }

    private static Set<String> missingReferencesOf(
            Map<String, Object> elementFields, Map<String, Object> rendered, List<EmbedSlot> children) {
        Set<String> missing = new LinkedHashSet<>();
        for (EmbedSlot child : children) {
            if (child.path() == null || namesNothing(elementFields, child)) {
                continue;
            }
            Object at = rendered.get(child.path());
            if (at == null || (at instanceof List<?> list && list.isEmpty())) {
                missing.add(child.path());
            }
        }
        return missing;
    }

    /**
     * Whether an element names no row for a referenced slot: every place the slot may be read from - its own
     * reference and each alternative - is keyed by nulls only. An element that names a row through any one
     * of them is missing that row when the slot renders absent.
     */
    private static boolean namesNothing(Map<String, Object> fields, EmbedSlot child) {
        if (!child.isReference()) {
            return child.subtreeReference().stream().allMatch(field -> fields.get(field) == null);
        }
        for (EmbedSlot.Reference reference : child.references()) {
            if (!NestKeys.valuesOf(fields, reference.referenceFields()).stream().allMatch(Objects::isNull)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Writes a level's rollup fields on the map that holds the level, refusing a field whose name the map
     * already carries. A null result is written as a null rather than left out: a field that stops being
     * written is left standing in a keyed target at its last value, which is the one thing an incomplete
     * total must not do.
     */
    private void writeRollups(Map<String, Object> document, EmbedSlot slot, List<RollupElement> live,
            String root, RollupLevel level, Map<String, String> occupied) {
        long began = foldTimer == null ? 0L : System.nanoTime();
        Map<String, Object> values = RollupFold.apply(slot.rollups(), live, root);
        if (foldTimer != null) {
            foldTimer.accept(System.nanoTime() - began);
        }
        for (Map.Entry<String, Object> value : values.entrySet()) {
            String field = value.getKey();
            if (document.containsKey(field)) {
                throw new TapstateException(RollupError.FIELD_CONFLICT, Map.of("field", field,
                        "level", level.name(), "other", occupied.getOrDefault(field, "a field the row carries")), null);
            }
            document.put(field, value.getValue());
            occupied.putIfAbsent(field, slot.diagnosticPath() + " rollup field");
        }
    }

    /** Count observed members before using current replica images for the output. */
    private static Optional<ElementNode> onlyLive(
            Map<List<Object>, ElementNode> elements, Map<String, Object> parentFields, EmbedSlot slot) {
        ElementNode found = null;
        int live = 0;
        if (elements != null) {
            for (ElementNode element : elements.values()) {
                if (!element.deleted()
                        && NestKeys.matchesPredicates(element.fields, parentFields, slot.matchPredicates())) {
                    live++;
                    if (element.visible()) found = element;
                }
            }
        }
        if (live > 1) {
            var code = slot.as() == EmbedAs.FLAT ? NestError.FLAT_CARDINALITY_VIOLATION
                    : NestError.OBJECT_CARDINALITY_VIOLATION;
            throw new TapstateException(code, Map.of("embedPath", slot.relationDescription(), "rows", live), null);
        }
        return Optional.ofNullable(found);
    }

    /** Merges one flat row after proving that none of its fields claims an occupied parent path. */
    private void mergeFlat(Map<String, Object> document, Map<String, Object> flat, EmbedSlot slot,
            Map<String, String> occupied, boolean rememberTopLevelFlatFields) {
        Map<String, String> conflicts = new LinkedHashMap<>();
        for (String field : new TreeSet<>(flat.keySet())) {
            for (String existing : new TreeSet<>(occupied.keySet())) {
                if (NestTopology.pathsOverlap(field, existing)) {
                    conflicts.put(field, occupied.get(existing));
                    break;
                }
            }
        }
        if (!conflicts.isEmpty()) {
            throw new TapstateException(NestError.FLAT_FIELD_CONFLICT,
                    Map.of("embedPath", slot.diagnosticPath(),
                            "fields", String.join(", ", conflicts.keySet()),
                            "occupiedBy", String.join(", ", new TreeSet<>(conflicts.values()))), null);
        }
        document.putAll(flat);
        flat.keySet().forEach(field -> occupied.put(field, slot.diagnosticPath()));
        if (rememberTopLevelFlatFields) {
            flatFields().computeIfAbsent(slot.diagnosticPath(), ignored -> new LinkedHashSet<>())
                    .addAll(flat.keySet());
        }
    }

    private Map<String, Set<String>> flatFields() {
        if (flatFields == null) {
            flatFields = new LinkedHashMap<>();
        }
        return flatFields;
    }

    private static boolean wins(SourceOrder candidate, SourceOrder held) {
        return held == null || candidate.compareTo(held) > 0;
    }

    private static Map<String, Object> copyOf(Map<String, Object> fields) {
        return Collections.unmodifiableMap(new LinkedHashMap<>(fields));
    }

    /** One element as last applied: its row, or null once deleted, the order that put it there, and its own embeds. */
    private static final class ElementNode implements Serializable {

        /** Said rather than derived, for the reason the assembly holding this gives. */
        private static final long serialVersionUID = 1L;

        private Map<String, Object> fields;
        // Absent in private full-image state. The default false keeps those rows self-contained.
        private boolean replicaKey;
        private transient Map<String, Object> image;
        private SourceOrder order;

        /**
         * Where the deletion that emptied this element came from, empty while it holds a row. It is what the
         * record of a deletion is weighed against before being dropped, and it is kept here rather than
         * worked out later because by then the change it came on is long gone.
         *
         * <p>The order alone and not the token that travelled with it: a token is what a frontier is written
         * down with, and nothing writes a frontier down from a record of a deletion. Keeping it would be a
         * second copy of every chain token in the document, held for as long as the deletions are.
         */
        private Map<String, SourceOrder> deletedAt = Map.of();

        private final Map<String, Map<List<Object>, ElementNode>> children = new LinkedHashMap<>();

        private ElementNode(Map<String, Object> fields, SourceOrder order,
                Map<String, ChainPosition> positions) {
            set(fields, order, positions);
        }

        private void set(Map<String, Object> newFields, SourceOrder newOrder,
                Map<String, ChainPosition> positions) {
            fields = newFields;
            replicaKey = false;
            image = null;
            order = newOrder;
            // An element brought back is no longer a record of a deletion, so what the deletion covered goes
            // with it: weighed against a floor later it would drop a row that is live.
            deletedAt = newFields == null ? ordersOf(positions) : Map.of();
        }

        private Map<String, SourceOrder> deletedAt() {
            return deletedAt;
        }

        private static Map<String, SourceOrder> ordersOf(Map<String, ChainPosition> positions) {
            Map<String, SourceOrder> orders = new LinkedHashMap<>();
            positions.forEach((chain, position) -> orders.put(chain, position.order()));
            return orders;
        }

        private Map<String, Object> fields() {
            if (!replicaKey) return fields;
            if (image == null) throw NestStateEncoding.unreadable("nest", "child-replica");
            return image;
        }

        private boolean visible() {
            return !deleted() && (!replicaKey || !fields().isEmpty());
        }

        private SourceOrder order() {
            return order;
        }

        private Map<String, Map<List<Object>, ElementNode>> children() {
            return children;
        }

        private boolean deleted() {
            return fields == null;
        }
    }

    /** The parent an element is waiting for: the embed the parent belongs to, and the value it answers to. */
    private record WaitingOn(List<String> pathId, Object identity) implements Serializable { }

    /**
     * Held until the row it hangs under arrives: either an element change to apply ({@code node} null),
     * or a whole node being moved, which is attached as it stands so its subtree travels with it.
     */
    private record Pending(NestElement held, ElementNode node) implements Serializable {
    }
}
