package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.event.PayloadBytes;
import io.tapstate.runtime.engine.nest.NestBinding;
import io.tapstate.runtime.engine.nest.NestLookup;
import io.tapstate.runtime.engine.nest.NestReplicaKeys;
import io.tapstate.runtime.engine.nest.NestVertex;
import io.tapstate.runtime.engine.nest.NestTopology;
import io.tapstate.runtime.srs.SrsReplicaLookup;
import io.tapstate.runtime.srs.SrsReplicaRows;
import io.tapstate.spi.sink.internal.SourceNumbers;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsConsumerRun;
import io.tapstate.spi.store.SrsReplicaControl;
import io.tapstate.spi.store.SrsReplicaControlStore;
import io.tapstate.spi.store.SrsReplicaId;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

/** Reads each selected lookup row from the table and replica key bound to the original consumer. */
record ScopedNestReplicaLookups(Map<String, Input> inputs, Map<String, List<SnapshotInput>> snapshots,
        ScopedNestLoad delivery, Map<String, List<NestTopology.Branch>> trees, Map<String, Integer> widths,
        Map<String, Map<String, Projection>> bindings, Map<String, Projection> lookupProjections)
        implements NestBinding.ReplicaLookups {
    static final String STORES = "tapstate.nest-replica-lookup-stores";
    private static final int KEYS_PER_QUERY = 256;
    private static final int SELECTED_KEYS_PER_PAGE = 16;
    private static final int QUERIES_PER_HEALTH_CHECK = 256 / SELECTED_KEYS_PER_PAGE;
    private static final long WAIT_MILLIS = 100;
    static final long TREE_BYTES = 32L * 1024 * 1024;
    private static final long SELECTED_BYTES_PER_QUERY = 8L * 1024 * 1024;

    @FunctionalInterface
    interface OpenStores {
        Stores open(CacheBusinessScope scope, Runnable active);
    }

    record Stores(SrsReplicaControlStore controls, io.tapstate.spi.store.SrsReplicaLookup rows,
            BiConsumer<SrsReplicaId, String> requireHealthy) {}

    record Input(SrsConsumerRun run, String source, String binding, String database, String schema, String table,
            long floor, long keyVersion, List<String> rowKey, String preservedIdField) implements Serializable {
        Input {
            rowKey = List.copyOf(rowKey);
        }

        SrsReplicaId id() {
            return new SrsReplicaId(run.cacheScope(), source, binding, database, schema, table);
        }
    }

    /** Bound by the full-load preparation to one child in the same captured source as the root. */
    record SnapshotInput(Input replica, int inboundOrdinal, String stream, long generation, long epoch,
            int maxRows, long maxBsonBytes, Set<String> int32Keys) implements Serializable {
        SnapshotInput(Input replica, int inboundOrdinal, String stream, long generation, long epoch,
                int maxRows, long maxBsonBytes) {
            this(replica, inboundOrdinal, stream, generation, epoch, maxRows, maxBsonBytes, Set.of());
        }

        SnapshotInput {
            int32Keys = Set.copyOf(int32Keys);
            if (generation < 1 || epoch < 1 || maxRows < 1 || maxBsonBytes < 1) {
                throw new IllegalArgumentException("invalid replica snapshot binding");
            }
        }
    }

    record Projection(Input input, String stream, List<String> key, List<NestBinding.OutputStage> stages, boolean finite)
            implements Serializable {
        Projection {
            key = List.copyOf(key);
            stages = List.copyOf(stages);
        }
    }

    ScopedNestReplicaLookups(Map<String, Input> inputs, Map<String, List<SnapshotInput>> snapshots,
            ScopedNestLoad delivery, Map<String, List<NestTopology.Branch>> trees, Map<String, Integer> widths) {
        this(inputs, snapshots, delivery, trees, widths, Map.of(), Map.of());
    }

    ScopedNestReplicaLookups(Map<String, Input> inputs) {
        this(inputs, Map.of(), null, Map.of(), Map.of());
    }

    ScopedNestReplicaLookups {
        inputs = Map.copyOf(inputs);
        bindings = Map.copyOf(bindings);
        lookupProjections = Map.copyOf(lookupProjections);
        trees = Map.copyOf(trees);
        widths = Map.copyOf(widths);
        var prepared = new LinkedHashMap<String, List<SnapshotInput>>();
        snapshots.forEach((step, children) -> prepared.put(step, List.copyOf(children)));
        snapshots = Map.copyOf(prepared);
    }

    @Override
    public <T> T readBatch(HazelcastInstance member, Supplier<T> reads) {
        return member.getUserContext().get(ScopedSrsReplicaHealth.CONTEXT) instanceof ScopedSrsReplicaHealth health
                ? health.readNestBatch(reads) : reads.get();
    }

    @Override
    public Map<String, NestBinding.RowSource> bindRows(HazelcastInstance member, NestVertex root) {
        var result = new LinkedHashMap<String, NestBinding.RowSource>();
        var readers = new LinkedHashMap<Input, Read>();
        bindings.getOrDefault(root.name(), Map.of()).forEach((alias, projection) -> {
            var input = projection.input();
            long generation = snapshots.getOrDefault(root.name(), List.of()).stream()
                    .filter(child -> child.replica().equals(input)).mapToLong(SnapshotInput::generation)
                    .findFirst().orElse(0L);
            var reader = readers.computeIfAbsent(input, key -> open(member, key, null, generation));
            result.put(alias, new Projected(reader, projection));
        });
        return result;
    }

    private static final class Projected implements NestBinding.RowSource, NestBinding.ReplicaLookup {
        private final Read reader;
        private final Projection projection;
        private final List<? extends io.tapstate.spi.transform.TransformPort> stages;

        Projected(Read reader, Projection projection) {
            this.reader = reader;
            this.projection = projection;
            stages = projection.stages().stream().map(stage -> stage.factory().get()).toList();
        }

        @Override public List<String> key() { return projection.key(); }
        @Override public Object scope() { return reader; }
        @Override public void check() { reader.check(); }

        @Override public Optional<Map<Object, Map<String, Object>>> tryReadGroup(Map<Object, Map<String, Object>> keys) {
            return reader.tryReadGroup(keys);
        }

        @Override public boolean advancedBeyond(SourceOrder order) {
            // A finite load has no tail that can supply a later withdrawal.
            if (projection.finite()) throw reader.unavailable(null);
            return reader.advancedBeyond(order);
        }
        @Override public Map<String, Object> selection(Map<String, Object> row) {
            return reader.relation.selection(row, key());
        }

        @Override public Map<Object, Map<String, Object>> read(Map<Object, Map<String, Object>> selections) {
            var keys = new LinkedHashMap<Object, Map<String, Object>>();
            selections.forEach((key, selection) -> keys.put(key, selection.isEmpty() ? Map.of() : physical(selection)));
            var result = readPhysical(keys);
            result.replaceAll((key, row) -> {
                var image = row.isEmpty() ? row : NestReplicaKeys.logicalKeys(project(row), selections.get(key), false);
                return !image.isEmpty() && reader.matches(key, image) ? image : Map.of();
            });
            return result;
        }
        @Override public void await(Envelope event) { reader.await(event); }
        @Override public Map<String, Object> physical(Map<String, Object> selection) {
            var result = new LinkedHashMap<String, Object>();
            for (int i = 0; i < key().size(); i++)
                result.put(projection.input().rowKey().get(i), selection.get(key().get(i)));
            // A compact direct image also proves its relation keys. The query still uses only the row identity.
            if (stages.isEmpty() && selection.size() > result.size()) {
                selection.forEach((field, value) -> {
                    if (NestReplicaKeys.carriedInt(value)) result.putIfAbsent(field, value);
                });
            }
            return result;
        }
        @Override public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> keys) {
            return reader.readPhysical(keys);
        }
        @Override public Map<String, Object> project(Map<String, Object> row) {
            if (stages.isEmpty()) return row;
            var event = Envelope.read(0, projection.stream(), row, null);
            for (var stage : stages) {
                var output = stage.transform(event);
                if (output.isEmpty()) return Map.of();
                if (output.size() != 1) throw reader.unavailable(null);
                event = output.getFirst();
            }
            return event.after();
        }
    }

    @Override
    public NestBinding.ReplicaLookup bind(HazelcastInstance member, NestLookup lookup) {
        var input = inputs.get(lookup.mapName());
        if (input == null) return null;
        var pinned = snapshots.values().stream().flatMap(List::stream)
                .filter(child -> child.replica().equals(input)).findFirst();
        var reader = open(member, input, lookup, pinned.map(SnapshotInput::generation).orElse(0L));
        var path = lookupProjections.get(lookup.mapName());
        return path == null || path.stages().isEmpty() ? reader : new Projected(reader, path);
    }

    @Override
    public NestBinding.ReplicaSnapshotRows bindSnapshot(HazelcastInstance member, NestVertex root) {
        var selected = snapshots.get(root.name());
        if (selected == null) return null;
        var reads = trees.get(root.name()).stream().map(branch -> {
            var child = selected.stream().filter(c -> c.inboundOrdinal() == branch.ordinal()).findFirst().orElseThrow();
            return new SnapshotRead(child, branch, open(member, child.replica(), null, child.generation()));
        }).toList();
        return new SnapshotReads(reads, delivery != null && delivery.owner().equals(root.name())
                ? delivery.bind(member) : null);
    }

    @Override
    public int snapshotWidth(String owner) { return widths.getOrDefault(owner, 0); }

    @Override
    public Set<String> coveredSnapshotStreams() {
        return snapshots.values().stream().flatMap(List::stream).map(SnapshotInput::stream)
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    private record SnapshotReads(List<SnapshotRead> reads, NestBinding.SnapshotWrites writes) implements NestBinding.ReplicaSnapshotRows {
        @Override
        public Optional<List<NestBinding.SnapshotChild>> read(List<Envelope> roots) {
            return readAt(List.of(), roots, false);
        }

        @Override
        public List<NestBinding.SnapshotChild> descendants(List<String> path, Envelope parent) {
            return readAt(path, List.of(parent), true).orElseThrow();
        }

        private Optional<List<NestBinding.SnapshotChild>> readAt(List<String> path, List<Envelope> roots,
                boolean registersMembership) {
            var children = new ArrayList<NestBinding.SnapshotChild>();
            long budget = reads.stream().mapToLong(read -> read.child().maxBsonBytes()).min().orElseThrow();
            var levels = new LinkedHashMap<List<String>, List<Envelope>>();
            levels.put(path, roots);
            for (var read : reads) {
                if (Thread.currentThread().isInterrupted()) throw read.reader().unavailable(null);
                var parents = levels.getOrDefault(read.branch().parentPath(), List.of());
                if (parents.isEmpty()) continue;
                var matches = new ArrayList<Envelope>();
                budget = read.read(parents, matches, budget, roots.size() == 1, registersMembership);
                if (budget < 0) return Optional.empty();
                for (var row : matches) children.add(new NestBinding.SnapshotChild(read.child().inboundOrdinal(), row));
                if (read.branch().lookup() == null) levels.put(read.branch().edge().pathId(), matches);
            }
            return Optional.of(List.copyOf(children));
        }

        @Override
        public List<NestTopology.Branch> branches() { return reads.stream().map(SnapshotRead::branch).toList(); }

        @Override
        public List<String> rowKey(int ordinal) {
            return at(ordinal).child().replica().rowKey();
        }

        @Override
        public Map<Object, Map<String, Object>> selected(int ordinal, Map<Object, Map<String, Object>> keys) {
            return at(ordinal).reader().read(keys);
        }

        @Override
        public void await(int ordinal, Envelope event) {
            at(ordinal).reader().await(event);
        }

        @Override
        public void awaitCascade(int ordinal, Map<String, ChainPosition> positions) {
            var read = at(ordinal);
            var position = positions.get(read.child().stream());
            if (position != null) read.reader().awaitPosition(position);
        }

        private SnapshotRead at(int ordinal) {
            return reads.stream().filter(read -> read.child().inboundOrdinal() == ordinal).findFirst().orElseThrow();
        }

        @Override
        public Set<Integer> coveredOrdinals() {
            return reads.stream().map(read -> read.child().inboundOrdinal())
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
        }
    }

    private static Read open(HazelcastInstance member, Input input, NestLookup relation, long generation) {
        var active = ScopedSrsConsumerAccess.bind(member, input.run()).requireActive();
        if (!(member.getUserContext().get(STORES) instanceof OpenStores views)) {
            throw ScopedSrsConsumerAccess.refused(input.run());
        }
        return new Read(input, relation, views.open(input.run().cacheScope(), active), active, generation);
    }

    private record SnapshotRead(SnapshotInput child, NestTopology.Branch branch, Read reader) {
        long read(List<Envelope> parents, List<Envelope> matches, long budget, boolean singleRoot,
                boolean registersMembership) {
            var fields = branch.edge().keyFields();
            var predicates = parents.stream().map(this::predicate)
                    .filter(p -> !p.containsValue(null))
                    .distinct().toList();
            var first = parents.getFirst();
            var position = new ChainPosition(SourceOrder.snapshotRow(child.epoch()), null);
            for (int start = 0; start < predicates.size(); start += KEYS_PER_QUERY) {
                if (Thread.currentThread().isInterrupted()) throw reader.unavailable(null);
                var keys = predicates.subList(start, Math.min(start + KEYS_PER_QUERY, predicates.size()));
                var batch = reader.matching(keys, fields, child.maxRows(), Math.max(1, budget));
                long retained = batch.rows().stream().mapToLong(PayloadBytes::ofRow).sum();
                if (batch.budgetExceeded() || retained > budget || matches.size() + (long)batch.rows().size() > child.maxRows()) {
                    if (!singleRoot) return -1;
                    throw new TapstateException(IoError.DOCUMENT_TOO_LARGE, Map.of("id", child.stream()), null);
                }
                budget -= retained;
                for (var physical : batch.rows()) {
                    var row = match(keys, physical);
                    if (row.isEmpty()) continue;
                    if (registersMembership) row = membershipImage(row);
                    matches.add(Envelope.read(first.ts(), child.stream(), row, null)
                            .withPositions(Map.of(child.stream(), position)));
                }
            }
            return budget;
        }

        private Map<String, Object> match(List<Map<String, Object>> keys, Map<String, Object> row) {
            if (branch.matches(keys, row)) return row;
            for (var key : keys) {
                var logical = NestReplicaKeys.logicalKeys(row, key, true);
                // A BIGINT parent has no width marker. Only a declared INT association
                // can recover the child's logical Long from its physical replica value.
                for (var field : branch.edge().keyFields()) {
                    if (child.int32Keys().contains(field) && key.get(field) instanceof Long requested
                            && row.get(field) instanceof Integer stored
                            && requested.longValue() == stored.longValue()) {
                        if (logical == row) logical = new LinkedHashMap<>(row);
                        logical.put(field, SourceNumbers.carry(stored));
                    }
                }
                if (logical != row && branch.matches(List.of(key), logical)) return logical;
            }
            return Map.of();
        }

        private Map<String, Object> membershipImage(Map<String, Object> row) {
            // Synthetic READs and captured changes must address the same member. A replica
            // retains a marked Int32 as BSON Int32, while the capture uses its logical Long key.
            var image = row;
            for (var field : child.int32Keys()) {
                if (row.get(field) instanceof Integer value) {
                    if (image == row) image = new LinkedHashMap<>(row);
                    image.put(field, SourceNumbers.carry(value));
                }
            }
            return image;
        }

        private Map<String, Object> predicate(Envelope parent) {
            Map<String, Object> key = new LinkedHashMap<>();
            for (int i = 0; i < branch.parentFields().size(); i++) {
                key.put(branch.edge().keyFields().get(i), parent.after().get(branch.parentFields().get(i)));
            }
            return key;
        }
    }

    private static final class Read implements NestBinding.SharedLookup {
        private final Input input;
        private final NestLookup relation;
        private final Stores stores;
        private final Runnable active;
        private final SrsReplicaId id;
        private final boolean prepared;
        private long generation;
        private long applied = Long.MIN_VALUE;
        private SrsReplicaLookup lookup;

        Read(Input input, NestLookup relation, Stores stores, Runnable active, long generation) {
            this.prepared = generation > 0;
            this.generation = generation;
            this.input = input;
            this.relation = relation;
            this.stores = stores;
            this.active = active;
            this.id = input.id();
        }

        @Override
        public synchronized void await(Envelope event) {
            awaitPosition(event.position());
        }

        private synchronized void awaitPosition(ChainPosition position) {
            if (position == null) throw unavailable(null);
            require(Math.max(input.floor(), position.order().seq()));
        }

        private synchronized void check() {
            require(input.floor());
        }

        @Override
        public synchronized Object readScope() {
            // Group only pinned readers. The following physical read checks health and
            // validates this generation together with the rows, even on a warm reader.
            ready(input.floor());
            return List.of(input, generation);
        }

        @Override
        public Object identity(Map<String, Object> selected) {
            return input.rowKey().stream().map(selected::get).toList();
        }

        @Override
        public boolean matches(Object key, Map<String, Object> row) {
            return relation == null || !row.isEmpty() && relation.matchesRelation(key, row);
        }

        @Override
        public Map<Object, Map<String, Object>> read(Map<Object, Map<String, Object>> selected) {
            var resolved = readPhysical(selected);
            if (relation != null) resolved.replaceAll((key, row) -> matches(key, row) ? row : Map.of());
            return resolved;
        }

        @Override
        public synchronized Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> selected) {
            Map<Object, Map<String, Object>> resolved = new LinkedHashMap<>();
            Map<Object, Map<String, Object>> batch = new LinkedHashMap<>();
            ready(input.floor());
            int pages = 0;
            long batchBytes = 0;
            for (var entry : selected.entrySet()) {
                var key = entry.getKey();
                var row = entry.getValue();
                resolved.put(key, Map.of());
                if (row.isEmpty()) continue;
                long rowBytes = PayloadBytes.ofRow(row);
                if (!batch.isEmpty() && (batch.size() == SELECTED_KEYS_PER_PAGE
                        || rowBytes > SELECTED_BYTES_PER_QUERY - batchBytes)) {
                    readBatch(batch, resolved, pages++);
                    batch.clear();
                    batchBytes = 0;
                }
                batch.put(key, row);
                batchBytes += rowBytes;
            }
            if (!batch.isEmpty()) readBatch(batch, resolved, pages++);
            if (pages > 1) stores.requireHealthy().accept(id, input.run().miningChainId());
            return resolved;
        }

        @Override
        public Map<String, Object> selection(Map<String, Object> row) {
            return relation != null ? relation.selection(row, input.rowKey()) : row;
        }

        @Override
        public synchronized Map<Object, Map<String, Object>> discover(Set<List<Object>> keys) {
            if (!prepared || relation == null) return Map.of();
            var result = new LinkedHashMap<Object, Map<String, Object>>();
            var distinct = List.copyOf(keys);
            var fields = relation.partitionKey();
            for (int start = 0; start < distinct.size(); start += KEYS_PER_QUERY) {
                var group = distinct.subList(start, Math.min(start + KEYS_PER_QUERY, distinct.size()));
                var predicates = new ArrayList<Map<String, Object>>();
                for (var key : group) {
                    var equality = new LinkedHashMap<String, Object>();
                    for (int i = 0; i < fields.size(); i++) equality.put(fields.get(i), key.get(i));
                    predicates.add(equality);
                    result.put(key, NestLookup.gone());
                }
                var batch = matching(predicates, fields,
                        Math.toIntExact(io.tapstate.runtime.engine.nest.NestSettings.DEFAULT_ELEMENT_LIMIT), TREE_BYTES);
                if (batch.budgetExceeded()) throw new TapstateException(IoError.DOCUMENT_TOO_LARGE,
                        Map.of("id", input.table()), null);
                for (var row : batch.rows()) {
                    for (var key : group) {
                        if (!relation.matchesRelation(key, row)) continue;
                        relation.checkSelection(result.get(key), row, input.rowKey(), input.table());
                        result.put(key, selection(row));
                    }
                }
            }
            return result;
        }

        synchronized Optional<Map<Object, Map<String, Object>>> tryReadGroup(Map<Object, Map<String, Object>> keys) {
            if (!(stores.rows() instanceof io.tapstate.spi.store.SrsReplicaLookup.Bounded)) return Optional.empty();
            long remaining = SELECTED_BYTES_PER_QUERY;
            for (var key : keys.values()) {
                remaining -= PayloadBytes.ofRow(key);
                if (remaining < 0) return Optional.empty();
            }
            ready(input.floor());
            try {
                var selected = readReplica(() -> lookup.selectedWithin(id, generation, input.keyVersion(), input.floor(),
                        keys, TREE_BYTES), true);
                if (selected.budgetExceeded()) return Optional.empty();
                selected.rows().replaceAll((key, row) -> NestReplicaKeys.logicalKeys(row, keys.get(key), true));
                return Optional.of(selected.rows());
            } catch (SrsReplicaRows.Failure invalid) {
                throw new TapstateException(IoError.SRS_REPLICA_IMAGE_UNPROVEN,
                        Map.of("source", id.sourceId(), "table", id.table()), invalid);
            }
        }

        private void readBatch(Map<Object, Map<String, Object>> batch,
                Map<Object, Map<String, Object>> resolved, int page) {
            try {
                var selected = readReplica(() -> lookup.selected(id, generation, input.keyVersion(), input.floor(), batch),
                        page % QUERIES_PER_HEALTH_CHECK == 0);
                selected.forEach((key, row) -> resolved.put(key, NestReplicaKeys.logicalKeys(row, batch.get(key), relation == null)));
            } catch (SrsReplicaRows.Failure invalid) {
                throw new TapstateException(IoError.SRS_REPLICA_IMAGE_UNPROVEN,
                        Map.of("source", id.sourceId(), "table", id.table()), invalid);
            }
        }

        synchronized io.tapstate.spi.store.SrsReplicaLookup.Batch matching(List<Map<String, Object>> predicates,
                List<String> association, int maxRows, long maxBsonBytes) {
            ready(input.floor());
            return readReplica(() -> lookup.matchingWithin(id, generation, input.keyVersion(), input.floor(),
                    association, predicates, maxRows, maxBsonBytes), true);
        }

        private <T> T readReplica(Supplier<Optional<T>> read, boolean checkHealth) {
            long unreadableRevision = -1;
            for (;;) {
                active.run();
                if (checkHealth) stores.requireHealthy().accept(id, input.run().miningChainId());
                checkHealth = true;
                var found = read.get();
                if (found.isPresent()) return found.orElseThrow();
                var control = stores.controls().load(id).orElseThrow(() -> unavailable(null));
                if (!sameGeneration(control)) throw unavailable(null);
                if (control.pendingWrite() == null && control.canRead(generation, input.keyVersion(), input.floor())) {
                    // A write can settle between the lookup's snapshot and this control read.
                    if (unreadableRevision == control.revision()) throw unavailable(null);
                    unreadableRevision = control.revision();
                    continue;
                }
                pause();
            }
        }

        private boolean sameGeneration(SrsReplicaControl control) {
            return control.generation() == generation && control.keyVersion() == input.keyVersion();
        }

        private synchronized boolean advancedBeyond(SourceOrder order) {
            require(input.floor());
            return applied > Math.max(input.floor(), order.seq());
        }

        private void ready(long required) {
            active.run();
            if (applied < required) require(required);
        }

        private void require(long required) {
            for (;;) {
                active.run();
                stores.requireHealthy().accept(id, input.run().miningChainId());
                var control = stores.controls().load(id).orElse(null);
                if (control != null && (generation != 0 ? !sameGeneration(control)
                        : control.keyVersion() != input.keyVersion())) throw unavailable(null);
                if (control != null && control.pendingWrite() == null
                        && control.canRead(control.generation(), input.keyVersion(), required)) {
                    generation = control.generation();
                    applied = control.acknowledgedThrough();
                    if (lookup == null) {
                        lookup = new SrsReplicaLookup(stores.rows(), new SrsReplicaRows(control.collection(),
                                input.rowKey(), "_id", input.preservedIdField()));
                    }
                    return;
                }
                pause();
            }
        }

        private void pause() {
            stores.requireHealthy().accept(id, input.run().miningChainId());
            try {
                Thread.sleep(WAIT_MILLIS);
                active.run();
            } catch (InterruptedException stop) {
                Thread.currentThread().interrupt();
                throw unavailable(stop);
            }
        }

        private TapstateException unavailable(Throwable cause) {
            return new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE,
                    Map.of("chain", input.run().miningChainId()), cause);
        }
    }
}
