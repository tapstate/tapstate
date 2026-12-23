package io.tapstate.runtime.engine.nest;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.PayloadBytes;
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

    void check() {
        var checked = new LinkedHashSet<>();
        for (var reader : sources.values()) if (checked.add(reader.scope())) reader.check();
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
        private final Map<Object, Group> groups = new LinkedHashMap<>();
        private long bytes;

        void add(List<String> path, Map<String, Object> relation, io.tapstate.core.event.SourceOrder order,
                Consumer<Map<String, Object>> accept) {
            var alias = aliases.get(path);
            var reader = sources.get(alias);
            var group = groups.computeIfAbsent(reader.scope(), ignored -> new Group(reader));
            var key = NestKeys.valuesOf(relation, reader.key(), namespace);
            group.keys.putIfAbsent(key, reader.physical(relation));
            group.deliveries.add(found -> {
                var row = found.get(key);
                var projected = row == null || row.isEmpty() ? Map.<String, Object>of() : reader.project(row);
                var retained = List.copyOf(columns.get(alias));
                if (projected.isEmpty() || !NestKeys.valuesOf(relation, retained, namespace)
                        .equals(NestKeys.valuesOf(projected, retained, namespace))) {
                    // A newer replica must not migrate this member ahead of its own input.
                    if (!reader.advancedBeyond(order))
                        throw NestStateEncoding.unreadable(namespace, "replica-row");
                    accept.accept(Map.of());
                } else accept.accept(projected);
            });
        }

        void resolve() {
            for (var group : groups.values()) {
                var found = group.reader.readPhysical(group.keys);
                for (var row : found.values()) {
                    bytes += PayloadBytes.ofRow(row);
                    if (bytes > 32L * 1024 * 1024)
                        throw new TapstateException(IoError.DOCUMENT_TOO_LARGE, Map.of("id", namespace), null);
                }
                group.deliveries.forEach(deliver -> deliver.accept(found));
            }
            groups.clear();
        }
    }

    private static final class Group {
        final NestBinding.RowSource reader;
        final Map<Object, Map<String, Object>> keys = new LinkedHashMap<>();
        final List<Consumer<Map<Object, Map<String, Object>>>> deliveries = new ArrayList<>();
        Group(NestBinding.RowSource reader) { this.reader = reader; }
    }
}
