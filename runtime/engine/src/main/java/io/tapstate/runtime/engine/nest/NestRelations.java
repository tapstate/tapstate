package io.tapstate.runtime.engine.nest;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.PayloadBytes;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.spi.store.IoError;
import java.util.*;
import java.util.function.Consumer;

/** Path-local selection rules. A read batch owns its rows until the current drain finishes. */
final class NestRelations {
    private final Map<String, NestBinding.RowSource> sources;
    private final Map<List<String>, String> aliases = new LinkedHashMap<>();
    private final Map<String, Set<String>> columns = new LinkedHashMap<>();
    private final String namespace;

    NestRelations(NestTopology tree, Map<String, NestBinding.RowSource> sources) {
        this.sources = Map.copyOf(sources);
        namespace = tree.assembler().mapName();
        for (var stream : tree.streams()) {
            String alias = stream.alias();
            aliases.put(stream.pathId(), alias);
            var keep = columns.computeIfAbsent(alias, ignored -> new LinkedHashSet<>());
            keep.addAll(sources.get(alias).key());
            if (stream.isRoot()) keep.addAll(tree.assembler().partitionKey());
            else {
                keep.addAll(stream.relation().rowKey());
                if (stream.arrayKey() != null) keep.addAll(stream.arrayKey());
                keep.addAll(stream.relation().on().keySet());
                columns.computeIfAbsent(stream.relation().parentAlias(), ignored -> new LinkedHashSet<>())
                        .addAll(stream.relation().on().values());
            }
        }
        for (var lookup : tree.lookups()) {
            columns.get(lookup.alias()).addAll(lookup.partitionKey());
            columns.get(lookup.referrerAlias()).addAll(lookup.referenceFields());
        }
    }

    List<String> replicaKey(String alias) {
        return sources.get(alias).key();
    }

    void await(String alias, Envelope event) {
        sources.get(alias).await(event);
    }

    Map<String, Object> select(List<String> path, Map<String, Object> image) {
        if (image == null) return null;
        var alias = aliases.get(path);
        var key = new LinkedHashMap<String, Object>();
        for (String column : columns.get(alias)) {
            if (image.containsKey(column)) key.put(column, image.get(column));
        }
        if (NestKeys.valuesOf(key, sources.get(alias).key(), namespace).contains(null))
            throw NestStateEncoding.unreadable(namespace, "replica-key");
        return key;
    }

    NestElement select(NestElement element) {
        return element.deletion() ? element : new NestElement(element.ref(), select(element.ref().pathId(), element.fields()),
                element.order(), element.positions(), element.movedFrom(), element.departed(), true);
    }

    /** Coalesce physical reads before applying each alias's projection and membership test. */
    final class Batch {
        private static final int READ_KEYS = 16;
        private static final int GROUP_KEYS = 256;
        private final Map<Object, Group> groups = new LinkedHashMap<>();
        private long bytes;

        void add(List<String> path, Map<String, Object> relation, SourceOrder order,
                Consumer<Map<String, Object>> accept) {
            var alias = aliases.get(path);
            var reader = sources.get(alias);
            var group = groups.computeIfAbsent(reader.scope(), ignored -> new Group(reader));
            var key = NestKeys.valuesOf(relation, reader.key(), namespace);
            group.keys.computeIfAbsent(key, ignored -> NestReplicaKeys.sharedRequest(reader.physical(relation)));
            group.deliveries.add(found -> {
                var row = found.get(key);
                var projected = row == null || row.isEmpty() ? Map.<String, Object>of()
                        : NestReplicaKeys.logicalKeys(reader.project(row), relation, true);
                var retained = List.copyOf(columns.get(alias));
                if (projected.isEmpty() || !NestKeys.valuesOf(relation, retained, namespace)
                        .equals(NestKeys.valuesOf(projected, retained, namespace))) {
                    // A continuous applied position covers all earlier mismatches of
                    // this reader in the same epoch. A matching row needs no such proof.
                    group.required.merge(new Proof(alias, order.epoch()), order,
                            (a, b) -> a.compareTo(b) >= 0 ? a : b);
                    group.missing.add(accept);
                } else accept.accept(projected);
            });
        }

        private static Map<Object, Map<String, Object>> take(
                Iterator<Map.Entry<Object, Map<String, Object>>> keys, int limit) {
            var selected = new LinkedHashMap<Object, Map<String, Object>>();
            while (keys.hasNext() && selected.size() < limit) {
                var key = keys.next();
                selected.put(key.getKey(), key.getValue());
            }
            return selected;
        }

        private boolean collect(Group group, Map<Object, Map<String, Object>> found) {
            for (var row : found.values()) {
                bytes += PayloadBytes.ofRow(row);
                if (bytes > 32L * 1024 * 1024) return false;
            }
            group.found.putAll(found);
            return true;
        }

        void resolve() {
            if (!resolveWithinBudget())
                throw new TapstateException(IoError.DOCUMENT_TOO_LARGE, Map.of("id", namespace), null);
        }

        boolean resolveWithinBudget() {
            // A physical read checks the replica in the same transaction as the rows.
            // Inputs with no selected rows still need a fresh check on every settlement.
            var checked = new LinkedHashSet<>(groups.keySet());
            for (var reader : sources.values()) if (checked.add(reader.scope())) reader.check();
            for (var group : groups.values()) {
                group.found = new LinkedHashMap<>();
                var keys = group.keys.entrySet().iterator();
                while (keys.hasNext()) {
                    var chunk = take(keys, GROUP_KEYS);
                    if (chunk.size() <= READ_KEYS) {
                        if (!collect(group, group.reader.readPhysical(chunk))) return false;
                        continue;
                    }
                    var combined = group.reader.tryReadGroup(chunk);
                    if (combined.isPresent()) {
                        if (!collect(group, combined.orElseThrow())) return false;
                        continue;
                    }
                    var remaining = chunk.entrySet().iterator();
                    while (remaining.hasNext()) {
                        if (!collect(group, group.reader.readPhysical(take(remaining, READ_KEYS)))) return false;
                    }
                }
            }
            // No assembly sees a partial hydration when the caller must split independent roots.
            for (var group : groups.values()) {
                group.deliveries.forEach(deliver -> deliver.accept(group.found));
                group.required.forEach((proof, order) -> {
                    if (!sources.get(proof.alias()).advancedBeyond(order))
                        throw NestStateEncoding.unreadable(namespace, "replica-row");
                });
                group.missing.forEach(accept -> accept.accept(Map.of()));
            }
            groups.clear();
            return true;
        }
    }

    private record Proof(String alias, long epoch) {}

    private static final class Group {
        final Map<Proof, SourceOrder> required = new LinkedHashMap<>();
        final List<Consumer<Map<String, Object>>> missing = new ArrayList<>();
        Map<Object, Map<String, Object>> found;
        final NestBinding.RowSource reader;
        final Map<Object, Map<String, Object>> keys = new LinkedHashMap<>();
        final List<Consumer<Map<Object, Map<String, Object>>>> deliveries = new ArrayList<>();
        Group(NestBinding.RowSource reader) { this.reader = reader; }
    }
}
