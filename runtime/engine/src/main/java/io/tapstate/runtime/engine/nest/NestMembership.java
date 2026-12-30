package io.tapstate.runtime.engine.nest;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.NestJoinSplit;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.PayloadBytes;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.runtime.engine.OperatorMapCoordinates;
import io.tapstate.spi.store.IoError;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.Function;

/**
 * One ordered input owner registers both sides before looking up a subtree. There is no
 * pre-read window: the next mutation waits until the current traversal hands off its last root.
 */
final class NestMembership {
    record Update(List<Object> key, boolean root, List<NestElement> elements,
            Map<String, Map<Object, Map<String, Object>>> references, boolean last) implements Serializable {}

    private record Change(NestStream stream, List<Object> oldKey, List<Object> key,
            Map<String, Object> before, NestMember next, boolean redrawOnly) {}
    private record Route(List<Object> key, List<List<Object>> parents) {}

    private NestRelations relations;
    private NestDeleteReplay deletions;

    NestMembership withDeleteReplay(NestDeleteReplay replay) {
        deletions = replay;
        return this;
    }


    NestMembership withRelations(NestRelations relations) {
        this.relations = relations;
        return this;
    }

    private final NestTopology topology;
    private final NestStore<NestMember> rows;
    private final NestReferencePages links;
    private final NestSettings settings;
    private final NestVertex root;
    private final Map<List<String>, List<NestStream>> children = new LinkedHashMap<>();
    private final Map<String, NestStore<Map<String, Object>>> selections = new LinkedHashMap<>();
    private final Map<List<String>, NestLookup> lookups = new LinkedHashMap<>();
    private final Map<List<String>, List<String>> childFields = new LinkedHashMap<>();
    private final Map<List<String>, List<String>> parentFields = new LinkedHashMap<>();
    private final Map<List<String>, List<NestJoinSplit.MatchPredicate>> filters = new LinkedHashMap<>();

    NestMembership(NestTopology topology, NestStore<NestMember> rows, NestStore<Set<Object>> links, NestSettings settings,
            Function<NestLookup, NestStore<Map<String, Object>>> lookupStore) {
        this.topology = topology;
        this.rows = rows;
        this.links = new NestReferencePages(links);
        this.settings = settings;
        root = topology.assembler();
        for (var lookup : topology.lookups()) {
            lookups.put(lookup.pathId(), lookup);
            selections.put(lookup.mapName(), lookupStore.apply(lookup));
        }
        for (var stream : topology.streams()) {
            if (stream.isRoot()) continue;
            var parent = parent(stream);
            children.computeIfAbsent(parent.pathId(), ignored -> new ArrayList<>()).add(stream);
            var on = stream.relation().on();
            var split = NestJoinSplit.ordinary(on, identity(parent), stream.relation().rowKey());
            filters.put(stream.pathId(), split.extraPredicates());
            childFields.put(stream.pathId(), List.copyOf(split.keyPairs().keySet()));
            parentFields.put(stream.pathId(), List.copyOf(split.keyPairs().values()));
        }
    }

    private NestStream parent(NestStream stream) {
        var path = stream.pathId();
        return topology.streamAt(path.subList(0, path.size() - 1));
    }

    private List<String> identity(NestStream stream) {
        return identity(root, stream);
    }

    private static List<String> identity(NestVertex root, NestStream stream) {
        if (stream.isRoot()) return root.partitionKey();
        if (!stream.relation().rowKey().isEmpty()) return stream.relation().rowKey();
        var local = new LinkedHashSet<>(stream.relation().on().keySet());
        if (stream.arrayKey() != null) local.addAll(stream.arrayKey());
        return List.copyOf(local);
    }

    private List<Object> key(NestStream stream, Map<String, Object> image) {
        return NestKeys.stateKeyOf(image, identity(stream), root.mapName(), stream.alias(), "row identity");
    }

    static List<Object> address(NestVertex root, NestStream stream, List<Object> key) {
        // Equal definitions on two paths share the same input row and ownership check.
        var address = new ArrayList<Object>();
        address.add(stream.alias());
        address.add(OperatorMapCoordinates.path(identity(root, stream)));
        if (!stream.isRoot() && stream.relation().rowKey().isEmpty())
            address.add(OperatorMapCoordinates.path(stream.pathId()));
        address.addAll(key);
        return Collections.unmodifiableList(address);
    }

    private NestMember row(NestStream stream, List<Object> key) {
        return rows.load(address(root, stream, key));
    }

    private List<Object> owner(NestStream stream, Map<String, Object> image) {
        var source = topology.sources().get(stream.alias());
        if (image == null) return List.of();
        var fields = source == null ? List.<String>of() : source.fields();
        if (fields.isEmpty() && relations != null) fields = relations.replicaKey(stream.alias());
        if (fields.isEmpty()) return List.of();
        var id = NestKeys.valuesOf(image, fields, root.mapName());
        return id.contains(null) ? List.of() : id;
    }

    private TapstateException conflict(NestStream stream, boolean local) {
        var source = topology.sources().get(stream.alias());
        return new TapstateException(local ? NestError.ELEMENT_KEY_COLLISION : NestError.ROW_KEY_COLLISION,
                Map.of("alias", stream.alias(), "table", source == null ? stream.alias() : source.table(),
                        "path", NestTopology.render(stream.pathId()),
                        "fields", String.join(", ", local ? stream.arrayKey() : identity(stream))), null);
    }

    // A legacy identity is local to an actual match, including every repeated parent-column predicate.
    private boolean hasPossibleLocalParent(NestStream stream, Map<String, Object> image) {
        if (stream.isRoot() || stream.arrayKey() == null || !stream.relation().rowKey().isEmpty()) return true;
        if (image == null) return false;
        var parent = new LinkedHashMap<String, Object>();
        var predicates = new ArrayList<NestJoinSplit.MatchPredicate>();
        stream.relation().on().forEach((child, column) -> {
            parent.putIfAbsent(column, image.get(child));
            predicates.add(new NestJoinSplit.MatchPredicate(child, column));
        });
        return NestKeys.matchesPredicates(image, parent, predicates);
    }

    private Change check(NestStream stream, Envelope event) {
        var order = NestKeys.orderOf(event);
        var image = NestKeys.rowOf(event);
        var key = key(stream, image);
        boolean tracked = stream.isRoot() ? root.inbound().getFirst().tracksKeyChanges()
                : stream.relation().trackKeyChanges();
        if (event.op() == Op.UPDATE) {
            var fields = new LinkedHashSet<String>();
            if (tracked) {
                fields.addAll(identity(stream));
                if (!stream.isRoot()) {
                    fields.addAll(stream.relation().on().keySet());
                    if (stream.arrayKey() != null) fields.addAll(stream.arrayKey());
                }
            }
            for (var child : children.getOrDefault(stream.pathId(), List.of())) {
                var lookup = lookups.get(child.pathId());
                if (lookup != null) NestKeys.requireBeforeImageWhereReferencesAreRecorded(lookup, event);
                if (child.relation().requiresMembership()) {
                    fields.addAll(identity(stream));
                    fields.addAll(child.relation().on().values());
                }
            }
            if (!fields.isEmpty()) {
                var table = topology.sources().get(stream.alias());
                NestKeys.requireEarlierColumns(new NestInbound(0, stream.alias(), stream.pathId(), identity(stream),
                        stream.arrayKey(), true, table == null ? stream.alias() : table.table()), event, List.copyOf(fields));
            }
        }
        var before = event.before();
        var oldKey = tracked && before != null ? key(stream, before) : key;
        var current = row(stream, key);
        var old = key.equals(oldKey) ? current : row(stream, oldKey);
        var needed = deletions != null && NestKeys.isDeletion(event) ? deleteColumns(stream) : List.<String>of();
        var withdrawal = deletions != null && NestKeys.isDeletion(event)
                && (before == null || !before.keySet().containsAll(needed))
                ? deletions.event(stream, event, oldKey, owner(stream, image)) : null;
        var retained = withdrawal == null ? null : withdrawal.read();
        if (retained != null) before = retained;
        if (withdrawal != null && retained == null && (later(current, event)
                || old != null && old.chain().equals(event.src()) && old.order().compareTo(order) >= 0))
            throw NestStateEncoding.unreadable(root.mapName(), "delete-withdrawal");
        if (later(current, event) || later(old, event)) {
            // The writer may be ahead of the sink. A replayed move still owes its old parents
            // a redraw even if another move (or reuse of the key) has replaced the row.
            // The log selects the affected tuples only. Build from the current registrations.
            // Root moves still need their original departure, without rolling registration back.
            if (event.op() == Op.READ || stream.isRoot() && oldKey.equals(key)) return null;
            return new Change(stream, oldKey, key, before,
                    new NestMember(event.src(), order, List.of(), event.after()), true);
        }
        var physical = owner(stream, image);
        var prior = owner(stream, before);
        boolean possible = hasPossibleLocalParent(stream, image);
        if (live(current) && possible && hasPossibleLocalParent(stream, current.relation())
                && !current.owner().isEmpty() && !physical.isEmpty() && !current.owner().equals(physical)) {
            if (NestKeys.isDeletion(event)) return null;
            if (event.op() != Op.UPDATE || !key.equals(oldKey) || !current.owner().equals(prior))
                throw conflict(stream, !stream.isRoot() && stream.arrayKey() != null && stream.relation().rowKey().isEmpty());
        }
        if (!key.equals(oldKey) && live(old) && hasPossibleLocalParent(stream, old.relation())
                && !old.owner().isEmpty() && !prior.isEmpty() && !old.owner().equals(prior))
            throw conflict(stream, !stream.isRoot() && stream.arrayKey() != null && stream.relation().rowKey().isEmpty());
        if (retained == null && live(old) && old.order().compareTo(order) < 0) before = old.relation();
        if (withdrawal != null && retained == null) {
            var keys = new LinkedHashMap<String, Object>();
            if (live(old) && old.order().compareTo(order) < 0)
                for (String field : needed) keys.put(field, before.get(field));
            before = withdrawal.protect(keys);
        }
        // A sparse delete already indexed this member when it protected its old relation.
        if (deletions != null && withdrawal == null && (NestKeys.isDeletion(event) || !oldKey.equals(key)))
            deletions.indexTombstone(stream, event, oldKey);
        if (live(current) && physical.isEmpty() && key.equals(oldKey)) physical = current.owner();
        if (event.op() == Op.READ && live(current) && current.order().equals(order)) {
            // A snapshot position is shared by all rows. Compare independent owners before folding.
            image = current.relation();
        }
        // Unmatched rows must still supply the bound physical identity before their contribution is omitted.
        if (!possible && !NestKeys.isDeletion(event) && relations != null)
            relations.select(stream.pathId(), image);
        return new Change(stream, oldKey, key, before, new NestMember(event.src(), order, physical,
                NestKeys.isDeletion(event) || !possible ? null : image), false);
    }

    private List<String> deleteColumns(NestStream stream) {
        var fields = new LinkedHashSet<>(identity(stream));
        if (!stream.isRoot()) fields.addAll(stream.relation().on().keySet());
        for (var child : children.getOrDefault(stream.pathId(), List.of())) fields.addAll(child.relation().on().values());
        return List.copyOf(fields);
    }

    private static boolean later(NestMember held, Envelope event) {
        return held != null && held.chain().equals(event.src()) && held.order().compareTo(NestKeys.orderOf(event)) > 0;
    }

    private static boolean live(NestMember member) {
        return member != null && member.relation() != null;
    }

    /** Full tuple for general edges. Keyed edges retain their typed route and numeric predicate comparison. */
    private List<Object> tuple(NestStream edge, Map<String, Object> image, boolean parentSide) {
        if (image == null) return null;
        var fields = (parentSide ? parentFields : childFields).get(edge.pathId());
        var values = NestKeys.stateKeyOf(image, fields, root.mapName(), edge.alias(), "relation", true);
        if (values.contains(null)) return null;
        for (Object v : values) {
            if (v instanceof Double d && d.isNaN() || v instanceof Float f && f.isNaN()) return null;
        }
        return values;
    }

    private static List<Object> group(NestStream edge, boolean parents, List<Object> tuple) {
        var values = new ArrayList<Object>();
        values.add(OperatorMapCoordinates.path(edge.pathId()));
        values.add(parents);
        values.addAll(tuple);
        return Collections.unmodifiableList(values);
    }

    private void register(NestStream edge, boolean parents, Change change) {
        var from = tuple(edge, change.before(), parents);
        var to = tuple(edge, change.next().relation(), parents);
        if (from != null && (!from.equals(to) || !change.oldKey().equals(change.key()))) {
            links.remove(NestLookup.bucketKey(group(edge, parents, from), NestLookup.bucketOf(change.oldKey())),
                    change.oldKey());
        }
        if (to != null) {
            var at = NestLookup.bucketKey(group(edge, parents, to), NestLookup.bucketOf(change.key()));
            links.addAll(Map.of(at, Set.of(change.key())));
        }
    }

    private Iterator<List<Object>> members(NestStream edge, boolean parents, List<Object> tuple) {
        if (tuple == null) return Collections.emptyIterator();
        var group = group(edge, parents, tuple);
        var range = links.count(List.of(group)).get(group);
        if (parents) {
            long limit = settings.referrersAllowedIn(root.mapName());
            if (range.count() > limit) throw new TapstateException(NestError.REFERENCE_FANOUT_LIMIT_EXCEEDED,
                    Map.of("refPath", NestTopology.render(edge.pathId()), "identity", edge.alias(),
                            "referrers", range.count(), "limit", limit), null);
        }
        return mapKeys(links.members(group, range));
    }

    @SuppressWarnings("unchecked")
    private static Iterator<List<Object>> mapKeys(Iterator<?> keys) {
        return (Iterator<List<Object>>) keys;
    }

    private boolean matches(NestStream edge, Map<String, Object> parent, Map<String, Object> child) {
        var value = tuple(edge, parent, true);
        return value != null && value.equals(tuple(edge, child, false))
                && NestKeys.matchesPredicates(child, parent, filters.get(edge.pathId()));
    }

    boolean needsDiscovery(NestStream stream, Envelope event) {
        var edges = children.getOrDefault(stream.pathId(), List.of());
        if (edges.isEmpty()) return false;
        if (event.op() == Op.READ || event.op() == Op.INSERT) return true;
        var current = row(stream, key(stream, event.after()));
        if (!live(current)) return true;
        for (var edge : edges) {
            var fields = List.copyOf(edge.relation().on().values());
            var next = NestKeys.valuesOf(event.after(), fields, root.mapName());
            if (tuple(edge, event.after(), true) != null
                    && (!next.equals(NestKeys.valuesOf(current.relation(), fields, root.mapName()))
                    || event.before() == null || !next.equals(NestKeys.valuesOf(event.before(), fields, root.mapName())))) return true;
        }
        return false;
    }

    Iterator<Update> apply(String alias, Envelope event) {
        if (relations != null) relations.await(alias, event);
        var changes = new ArrayList<Change>();
        for (var stream : topology.streams()) {
            if (!stream.alias().equals(alias)) continue;
            if (!stream.isRoot() && stream.relation().ignoreUpdates() && event.op() == Op.UPDATE) continue;
            var change = check(stream, event);
            if (change != null) changes.add(change);
        }
        for (var change : changes) if (!change.redrawOnly()) checkLocalKeys(change);
        for (var change : changes) {
            if (change.redrawOnly()) continue;
            var stream = change.stream();
            if (!change.oldKey().equals(change.key()))
                rows.save(address(root, stream, change.oldKey()), new NestMember(event.src(), change.next().order(), List.of(), null));
            var next = change.next();
            if (relations != null) next = new NestMember(next.chain(), next.order(), next.owner(),
                    relations.select(stream.pathId(), next.relation()));
            rows.save(address(root, stream, change.key()), next);
            var lookup = lookups.get(stream.pathId());
            if (lookup != null) select(lookup, change);
            else if (!stream.isRoot()) register(stream, false, change);
            for (var edge : children.getOrDefault(stream.pathId(), List.of())) register(edge, true, change);
        }
        // Look ahead by root key only. A blocked handoff must not materialize the next document.
        // A direct root event carries the committable position. For a self-join, send
        // the other roots as nonfinal touches before delivering that event.
        var direct = changes.stream().filter(change -> change.stream().isRoot()).findFirst().orElse(null);
        Iterator<List<Object>> roots = expand(changes.iterator(), change -> {
            if (change == direct) return Collections.emptyIterator();
            var keys = new LinkedHashSet<List<Object>>();
            keys.add(tuple(change.stream(), change.before(), false));
            keys.add(tuple(change.stream(), change.next().relation(), false));
            keys.remove(null);
            return expand(keys.iterator(), tuple -> expand(ascend(change.stream(), tuple, List.of(), change),
                    route -> {
                        var rootRow = row(topology.streamAt(List.of()), route.key());
                        if (!live(rootRow) || !firstRoute(rootRow.relation(), changes, change, route)) return Collections.emptyIterator();
                        return List.of(route.key()).iterator();
                    }));
        });
        return new Iterator<>() {
            private boolean pending = direct != null;

            @Override public boolean hasNext() { return pending || roots.hasNext(); }
            @Override public Update next() {
                if (pending && !roots.hasNext()) {
                    pending = false;
                    return build(direct.key(), true, true);
                }
                var key = roots.next();
                return build(key, false, !hasNext());
            }
        };
    }

    /** A missing entry means unseen. Only a withdrawal of the current owner records absence. */
    private void select(NestLookup lookup, Change change) {
        var store = selections.get(lookup.mapName());
        var before = change.before();
        var after = change.next().relation();
        var from = before == null ? null : NestKeys.valuesOf(before, lookup.partitionKey(), root.mapName());
        var to = after == null ? null : NestKeys.valuesOf(after, lookup.partitionKey(), root.mapName());
        if (from != null && !from.contains(null) && !from.equals(to)) {
            var previous = store.load(from);
            if (!lookup.alternative() || previous != null && !previous.isEmpty()
                    && key(change.stream(), previous).equals(change.oldKey())) store.save(from, NestLookup.gone());
        }
        if (to != null && !to.contains(null)) store.save(to, relations == null ? after : relations.select(change.stream().pathId(), after));
    }

    private void checkLocalKeys(Change change) {
        var stream = change.stream();
        var image = change.next().relation();
        if (image == null || stream.isRoot() || stream.arrayKey() == null || stream.relation().rowKey().isEmpty()
                || stream.arrayKey().containsAll(stream.relation().rowKey())) return;
        var tuple = tuple(stream, image, false);
        var others = members(stream, false, tuple);
        while (others.hasNext()) {
            var other = others.next();
            if (other.equals(change.oldKey()) || other.equals(change.key())) continue;
            var held = row(stream, other);
            if (!live(held) || !local(stream, image).equals(local(stream, held.relation()))) continue;
            var parents = members(stream, true, tuple);
            while (parents.hasNext()) {
                var parent = row(parent(stream), parents.next());
                if (live(parent) && matches(stream, parent.relation(), image) && matches(stream, parent.relation(), held.relation()))
                    throw conflict(stream, true);
            }
        }
    }

    private Iterator<Route> ascend(NestStream edge, List<Object> tuple, List<List<Object>> below, Change origin) {
        var parent = parent(edge);
        return expand(members(edge, true, tuple), key -> {
            var held = row(parent, key);
            if (!live(held) || !tuple.equals(tuple(edge, held.relation(), true))) return Collections.emptyIterator();
            if (edge == origin.stream() && !affected(origin, held.relation())) return Collections.emptyIterator();
            if (parent.isRoot()) return List.of(new Route(key, below)).iterator();
            var route = new ArrayList<List<Object>>();
            route.add(key);
            route.addAll(below);
            return ascend(parent, tuple(parent, held.relation(), false), route, origin);
        });
    }

    private boolean affected(Change change, Map<String, Object> parent) {
        return matches(change.stream(), parent, change.before()) || matches(change.stream(), parent, change.next().relation());
    }

    // Canonical path per root instead of a growing set of all roots already handed off.
    private boolean firstRoute(Map<String, Object> rootImage, List<Change> changes, Change source, Route route) {
        for (var change : changes) {
            if (change.stream().isRoot()) {
                if (change.key().equals(route.key())) return false;
                continue;
            }
            var path = new ArrayList<List<Object>>();
            if (find(rootImage, change, path)) return change == source && path.equals(route.parents());
        }
        return false;
    }

    private boolean find(Map<String, Object> image, Change change, List<List<Object>> path) {
        var target = change.stream().pathId();
        if (path.size() + 1 == target.size()) return affected(change, image);
        var edge = topology.streamAt(target.subList(0, path.size() + 1));
        var candidates = members(edge, false, tuple(edge, image, true));
        while (candidates.hasNext()) {
            var key = candidates.next();
            var held = row(edge, key);
            if (!live(held) || !matches(edge, image, held.relation())) continue;
            path.add(key);
            if (find(held.relation(), change, path)) return true;
            path.removeLast();
        }
        return false;
    }

    private List<Object> local(NestStream stream, Map<String, Object> image) {
        return stream.arrayKey() == null ? key(stream, image)
                : NestKeys.stateKeyOf(image, stream.arrayKey(), root.mapName(), stream.alias(), "element identity");
    }

    private Update build(List<Object> key, boolean own, boolean last) {
        var change = new Update(key, own, new ArrayList<>(), new LinkedHashMap<>(), last);
        var held = row(topology.streamAt(List.of()), key);
        if (live(held)) collect(change, List.of(), null, held.relation(), new long[]{0, PayloadBytes.ofRow(held.relation())});
        return change;
    }

    private void collect(Update change, List<String> path, Object parentId, Map<String, Object> parent, long[] budget) {
        for (var edge : children.getOrDefault(path, List.of())) {
            var lookup = lookups.get(edge.pathId());
            if (lookup != null) {
                // The selection is shared. Extra predicates are evaluated per parent at render.
                var link = NestKeys.valuesOf(parent, lookup.referenceFields(), root.mapName());
                if (!link.contains(null)) {
                    var selected = selections.get(lookup.mapName()).load(link);
                    if (selected != null) {
                        if (!selected.isEmpty() && matches(edge, parent, selected)) charge(budget, selected);
                        change.references().computeIfAbsent(lookup.mapName(), ignored -> new LinkedHashMap<>())
                                .put(link, selected);
                    }
                }
                continue;
            }
            var candidates = members(edge, false, tuple(edge, parent, true));
            var seen = new LinkedHashSet<List<Object>>();
            while (candidates.hasNext()) {
                var key = candidates.next();
                var child = row(edge, key);
                if (!live(child) || !matches(edge, parent, child.relation())) continue;
                var local = local(edge, child.relation());
                if (!seen.add(local)) throw conflict(edge, true);
                charge(budget, child.relation());
                var identity = children.containsKey(edge.pathId()) ? java.util.Arrays.asList(parentId, key) : null;
                var ref = new ElementRef(edge.pathId(), parentId, local, identity);
                change.elements().add(new NestElement(ref, child.relation(), child.order(), Map.of(), null, false, relations != null));
                collect(change, edge.pathId(), identity, child.relation(), budget);
            }
        }
    }

    private void charge(long[] budget, Map<String, Object> row) {
        long max = settings.elementsAllowedIn(root.mapName());
        if (++budget[0] > max) throw new TapstateException(NestError.ROOT_FANOUT_LIMIT_EXCEEDED,
                Map.of("rootKey", root.name(), "elements", budget[0], "limit", max), null);
        budget[1] += PayloadBytes.ofRow(row);
        if (budget[1] > 32L * 1024 * 1024)
            throw new TapstateException(IoError.DOCUMENT_TOO_LARGE, Map.of("id", root.name()), null);
    }

    /** Unlike Stream.flatMap().iterator(), this never drains an inner stream into a queue. */
    private static <T, R> Iterator<R> expand(Iterator<T> outer, Function<T, Iterator<R>> expand) {
        return new Iterator<>() {
            private Iterator<R> inner = Collections.emptyIterator();
            @Override public boolean hasNext() {
                while (!inner.hasNext() && outer.hasNext()) inner = expand.apply(outer.next());
                return inner.hasNext();
            }
            @Override public R next() {
                if (!hasNext()) throw new NoSuchElementException();
                return inner.next();
            }
        };
    }
}
