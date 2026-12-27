package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.sql.Expr;
import io.tapstate.core.sql.Expressions;
import io.tapstate.core.sql.JoinKind;
import io.tapstate.core.sql.JoinPlan;
import io.tapstate.core.sql.JoinTree;
import io.tapstate.runtime.srs.RowKeyV1;
import io.tapstate.runtime.srs.SrsReplicaRows;
import io.tapstate.spi.sink.internal.SourceNumbers;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsReplicaControl;
import io.tapstate.spi.store.SrsReplicaControlStore;
import io.tapstate.spi.store.SrsReplicaScan;
import io.tapstate.spi.store.SrsReplicaScan.Index;
import io.tapstate.spi.store.SrsReplicaScan.Table;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/** Streams combinations into a private revision. Publication requires a successful snapshot. */
final class JoinReplicaMatches {
    record Dimension(Table table, SrsReplicaRows rows, String chain, SrsReplicaControlStore controls,
            Runnable requireHealthy) {
        SrsReplicaControl current() {
            var held = controls.load(table.id()).orElseThrow(this::unavailable);
            if (held.generation() != table.generation() || held.keyVersion() != table.keyVersion()
                    || Thread.currentThread().isInterrupted()) throw unavailable();
            table.requireCompatible(held);
            return held;
        }

        TapstateException unavailable() {
            return new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", chain), null);
        }
    }
    record Match(String alias, Bytes identity) {}
    record Result(List<Match> matches, Map<String, Object> projection) {}

    private record Branch(String name, List<JoinTree.KeyPair> pairs, Index index) {
        boolean matches(Map<String, Object> fact, Map<String, Object> row) {
            for (var pair : pairs) {
                Object left = logical(fact.get(pair.left().column()));
                if (left == null || !left.equals(logical(row.get(pair.right().column())))) return false;
            }
            return true;
        }
    }

    private record Alias(String name, Dimension dimension, JoinKind kind, List<Branch> branches) {}

    private final JoinPlan plan;
    private final Map<String, List<String>> recoveryKeys;
    private final SrsReplicaScan store;
    private final SrsReplicaScan.Budget budget;
    private final List<Alias> aliases = new ArrayList<>();
    private final Set<Index> indexes = new LinkedHashSet<>();
    private LookupPage shared;

    JoinReplicaMatches(JoinPlan plan, Map<String, Dimension> dimensions,
            SrsReplicaScan store, SrsReplicaScan.Budget budget) {
        this(plan, dimensions, store, budget, Map.of());
    }

    JoinReplicaMatches(JoinPlan plan, Map<String, Dimension> dimensions,
            SrsReplicaScan store, SrsReplicaScan.Budget budget, Map<String, List<String>> primaryKeys) {
        var fact = plan.factSource().name();
        var keys = io.tapstate.runtime.engine.join.JoinDag.retainedKeyColumns(plan,
                primaryKeys.getOrDefault(fact, List.of()), primaryKeys);
        var byAlias = new LinkedHashMap<String, Set<String>>();
        for (var source : plan.from().sources()) {
            byAlias.computeIfAbsent(source.declared(), ignored -> new LinkedHashSet<>()).addAll(keys.get(source.name()));
        }
        this.recoveryKeys = new LinkedHashMap<>();
        byAlias.forEach((alias, columns) -> recoveryKeys.put(alias, List.copyOf(columns)));
        this.plan = plan;
        this.store = store;
        this.budget = budget;
        collect(plan.from(), dimensions);
    }

    // Projection can coerce away the source marker. Check only the inputs of selected
    // result columns, before evaluating even a nested expression.
    static List<String> selectedInputs(JoinPlan plan, List<String> keys, String alias) {
        var columns = new LinkedHashSet<String>();
        for (var field : plan.outputFields()) {
            if (keys.contains(field.name())) collectInputs(field.from(), alias, columns);
        }
        return List.copyOf(columns);
    }

    private static void collectInputs(Expr expression, String alias, Set<String> columns) {
        if (expression instanceof Expr.Column column && column.ref().source().equals(alias)) {
            columns.add(column.ref().column());
        } else if (expression instanceof Expr.Call call) {
            for (var argument : call.arguments()) collectInputs(argument, alias, columns);
        }
    }

    List<String> selectedFactInputs(List<String> keys) {
        return selectedInputs(plan, keys, plan.factSource().name());
    }

    void requireRecoveryKeys(String pipeline, String alias, Map<String, Object> row) {
        var keys = recoveryKeys.get(alias);
        io.tapstate.runtime.engine.join.JoinStateEncoding.requireCompatibleKeys(pipeline, keys, row);
        if (row == null || keys == null) return;
        // RowKeyV1 has no time-with-offset representation. Do not discard the offset
        // or wait until installing a reverse reference after a target transaction.
        for (String key : keys) {
            if (containsOffsetTime(row.get(key))) throw new TapstateException(IoError.DOCUMENT_INVALID,
                    Map.of("id", pipeline, "field", "join-association-key"), null);
        }
    }

    private static boolean containsOffsetTime(Object value) {
        while (value instanceof ConvertedValue carrier) value = carrier.value();
        if (value instanceof java.time.OffsetTime) return true;
        if (value instanceof Map<?, ?> map) value = map.values();
        if (value instanceof Object[] array) value = java.util.Arrays.asList(array);
        if (value instanceof java.util.Collection<?> children)
            for (var child : children) if (containsOffsetTime(child)) return true;
        return false;
    }

    void requireFactAssociations(String pipeline, Map<String, Object> row) {
        requireRecoveryKeys(pipeline, plan.factSource().name(), row);
    }

    void requireRecoveryFact(String pipeline, List<String> factKeys, Map<String, Object> row) {
        io.tapstate.runtime.engine.join.JoinStateEncoding.requireCompatibleKeys(pipeline, factKeys, row);
        requireFactAssociations(pipeline, row);
    }

    private void collect(JoinTree node, Map<String, Dimension> dimensions) {
        if (!(node instanceof JoinTree.Join join)) return;
        collect(join.left(), dimensions);
        if (!(join.right() instanceof JoinTree.Source source) || join.hasUncapturedCondition()
                || join.on().isEmpty() || join.kind() == JoinKind.FULL
                || join.on().stream().anyMatch(pair -> !pair.left().source().equals(plan.factSource().name()))) {
            throw new IllegalArgumentException("unvalidated Join plan");
        }
        var dimension = dimensions.get(source.declared());
        if (source.alternativeOf() == null) {
            aliases.add(new Alias(source.name(), dimension, join.kind(), new ArrayList<>()));
        }
        var alias = aliases.getLast();
        if (!alias.name().equals(source.declared())) throw new IllegalArgumentException("misplaced Join alternative");
        var fields = join.on().stream().map(pair -> dimension.rows().lookupField(pair.right().column()))
                .distinct().toList();
        var index = new Index(dimension.table(), fields);
        indexes.add(index);
        indexes.add(new Index(dimension.table(), List.of()));
        alias.branches().add(new Branch(source.name(), join.on(), index));
    }

    // All destinations have the same anchors. The first reader must enforce every
    // destination's numeric key requirements, including on subsequent snapshots.
    void includeRequirements(List<JoinReplicaMatches> peers) {
        var dimensions = new LinkedHashMap<String, Dimension>();
        for (var alias : aliases) dimensions.put(alias.name(), alias.dimension());
        for (var peer : peers) {
            for (var alias : peer.aliases) {
                if (alias.dimension().table().numericKey()) dimensions.put(alias.name(), alias.dimension());
            }
        }
        aliases.clear();
        indexes.clear();
        collect(plan.from(), dimensions);
    }

    boolean prepare() {
        return indexes.stream().allMatch(store::prepare);
    }

    /** Alias-specific reverse references include every matchable branch, including current misses. */
    Map<String, String> references(Map<String, Object> row, boolean dimension) {
        return references(row, dimension, null);
    }

    private Map<String, String> references(Map<String, Object> row, boolean dimension, Set<String> names) {
        var keys = new LinkedHashMap<String, String>();
        if (row == null) return keys;
        for (var alias : aliases) {
            if (names != null && !names.contains(alias.name())) continue;
            for (var branch : alias.branches()) {
                var values = new ArrayList<>();
                for (var pair : branch.pairs()) {
                    var column = dimension ? pair.right() : pair.left();
                    Object value = logical(row.get(column.column()));
                    if (value == null) break;
                    values.add(value);
                }
                if (values.size() == branch.pairs().size()) {
                    keys.put(branch.name(), java.util.Base64.getUrlEncoder().withoutPadding()
                            .encodeToString(RowKeyV1.encode(Map.of("key", values))));
                }
            }
        }
        return keys;
    }

    void persist(io.tapstate.runtime.engine.join.JoinStores stores, String instance, Map<String, Object> row) {
        var old = references(stores.fact(instance), false);
        var next = references(row, false);
        next.forEach((branch, key) -> {
            // A retry can encounter an index page written before an interrupted mirror update.
            int pages = stores.indexPageCount(branch, key);
            for (int page = 0; page < pages; page++) {
                if (stores.indexPage(branch, key, page).contains(instance)) return;
            }
            stores.indexAdd(branch, key, instance);
        });
        old.forEach((branch, key) -> {
            if (!key.equals(next.get(branch))) stores.indexRemove(branch, key, instance);
        });
        if (row == null) stores.removeFact(instance);
        else stores.putFact(instance, row);
    }

    private record Reference(String branch, String key) {}

    /** The same fact can reference both an old and a new tuple, or several OR branches.
     * Its first matching reference owns the recomputation, without an unbounded seen set. */
    boolean affected(Set<String> names, Map<String, Object> before, Map<String, Object> after,
            io.tapstate.runtime.engine.join.JoinStores state,
            java.util.function.BiConsumer<String, Map<String, Object>> visit) {
        var keys = new LinkedHashSet<Reference>();
        for (var row : java.util.Arrays.asList(before, after)) {
            if (row == null) continue;
            var lookup = references(row, true, names);
            for (var alias : aliases) {
                if (!names.contains(alias.name())) continue;
                for (var branch : alias.branches()) {
                    if (branch.pairs().stream().anyMatch(pair -> !row.containsKey(pair.right().column()))) return false;
                    var key = lookup.get(branch.name());
                    if (key != null) keys.add(new Reference(branch.name(), key));
                }
            }
        }
        for (var ref : keys) {
            int pages = state.indexPageCount(ref.branch(), ref.key());
            for (int page = 0; page < pages; page++) {
                var facts = state.indexPage(ref.branch(), ref.key(), page);
                for (var id : facts) {
                    var row = state.fact(id);
                    if (row == null) continue;
                    var current = references(row, false);
                    for (var match : keys) {
                        if (match.key().equals(current.get(match.branch()))) {
                            if (ref.equals(match)) visit.accept(id, row);
                            break;
                        }
                    }
                }
            }
        }
        return true;
    }

    void awaitApplied(Set<String> names, long through, Runnable guard) {
        for (var alias : aliases) {
            if (!names.contains(alias.name())) continue;
            var dimension = alias.dimension();
            var table = dimension.table();
            while (true) {
                guard.run();
                var held = dimension.current();
                if (held.pendingWrite() == null && held.canRead(table.generation(), table.keyVersion(), through)) break;
                dimension.requireHealthy().run();
                java.util.concurrent.locks.LockSupport.parkNanos(100_000_000L);
            }
        }
    }

    /** Recheck all aliases after a rejected snapshot, including dimensions unrelated to this event. */
    List<Long> awaitSnapshot() {
        if (shared != null) shared = new LookupPage();
        var revisions = new ArrayList<Long>(aliases.size());
        for (var alias : aliases) {
            var dimension = alias.dimension();
            var held = dimension.current();
            while (!dimension.table().readable(held)) {
                dimension.requireHealthy().run();
                java.util.concurrent.locks.LockSupport.parkNanos(100_000_000L);
                held = dimension.current();
            }
            revisions.add(held.revision());
        }
        return revisions;
    }

    /** Reuse only a complete single-page lookup for this one dimension event. The writer
     * is serial. Larger results and multi-alias combinations keep their own read view. */
    void withSharedLookup(Runnable action) {
        if (aliases.size() == 1 && aliases.getFirst().branches().size() == 1)
            shared = new LookupPage();
        try {
            action.run();
        } finally {
            shared = null;
        }
    }

    private static final class LookupPage {
        private Map<String, Object> predicate;
        private SrsReplicaScan.Page page;
        private long revision;

        void scan(long observed, SrsReplicaScan.View view, Index index, Map<String, Object> equality,
                SrsReplicaScan.Budget budget, Consumer<SrsReplicaScan.Page> emit) {
            if (observed >= 0 && revision == observed && equality.equals(predicate)) {
                if (page != null) emit.accept(page);
                return;
            }
            predicate = null;
            page = null;
            int[] count = {0};
            view.scan(index, equality, budget, next -> {
                page = ++count[0] == 1 ? next : null;
                emit.accept(next);
            });
            if (count[0] <= 1 && observed >= 0) {
                predicate = equality;
                revision = observed;
            }
        }
    }

    // A connector can return a different numeric carrier for the same projected value.
    // Preserve the exact preimage when the declared SQL type would round or truncate it.
    Map<String, Object> peerImage(Map<String, Object> stored) {
        var image = new LinkedHashMap<>(stored);
        for (var field : plan.outputFields()) {
            if (stored.get(field.name()) instanceof Number original && !nonFinite(original)
                    && Expressions.coerce(original, field.type()) instanceof Number converted && !nonFinite(converted)
                    && !original.equals(converted)
                    && new BigDecimal(original.toString()).compareTo(new BigDecimal(converted.toString())) == 0) {
                image.put(field.name(), converted);
            }
        }
        return image;
    }

    boolean missingOutput(Map<String, Object> row) {
        for (var field : plan.outputFields()) {
            if (!row.containsKey(field.name())) return true;
        }
        return false;
    }

    boolean enumerate(Map<String, Object> fact, Consumer<Result> stage) {
        var sources = new LinkedHashMap<String, Map<String, Object>>();
        sources.put(plan.factSource().name(), fact);
        if (shared == null) return store.snapshot(indexes, view -> expand(view, fact, sources, new ArrayList<>(), stage));
        // Sample before opening the snapshot. A newer revision cannot be assigned to an older page.
        var dimension = aliases.getFirst().dimension();
        var table = dimension.table();
        long stamp = dimension.controls().load(table.id())
                .filter(table::readable).map(SrsReplicaControl::revision).orElse(-1L);
        return store.snapshot(indexes, view -> {
            SrsReplicaScan.View lookup = (index, equality, limit, emit) ->
                    shared.scan(stamp, view, index, equality, limit, emit);
            expand(lookup, fact, sources, new ArrayList<>(), stage);
        });
    }

    private void expand(SrsReplicaScan.View view, Map<String, Object> fact,
            Map<String, Map<String, Object>> sources, List<Match> path, Consumer<Result> stage) {
        if (path.size() == aliases.size()) {
            var row = new LinkedHashMap<String, Object>();
            Map<String, Map<String, Object>> logical = null;
            for (var field : plan.outputFields()) {
                Object value;
                var column = io.tapstate.runtime.engine.join.JoinProjection.directColumn(plan, field.from());
                if (column != null) {
                    value = Expressions.evaluate(field.from(), sources);
                    // Physical BSON dimensions supply native integers, unlike the carried fact log.
                    if (field.type() == TapstateType.INT64 && value instanceof Integer integer
                            && !column.ref().source().equals(plan.factSource().name())) {
                        value = SourceNumbers.carry(integer);
                    }
                    row.put(field.name(), project(value, field.type()));
                } else {
                    if (logical == null) logical = logicalRows(sources);
                    value = Expressions.evaluate(field.from(), logical);
                    row.put(field.name(), Expressions.coerce(value, field.type()));
                }
            }
            stage.accept(new Result(List.copyOf(path), Collections.unmodifiableMap(row)));
            return;
        }
        var alias = aliases.get(path.size());
        var dimension = alias.dimension();
        boolean[] found = {false};
        for (var branch : alias.branches()) {
            var equality = predicate(branch, dimension.rows(), fact);
            if (equality == null) continue;
            var index = equality.isEmpty() ? new Index(dimension.table(), List.of()) : branch.index();
            view.scan(index, equality, budget, page -> {
                for (var stored : page.rows()) {
                    var row = dimension.rows().restore(stored);
                    // Within this snapshot a retained identity has just one image. Emit it from
                    // its first true branch, without retaining a set proportional to fan-out.
                    if (firstMatch(alias, fact, row) != branch) continue;
                    found[0] = true;
                    var id = Collections.singletonMap("id", stored.get(dimension.rows().identityField()));
                    path.add(new Match(alias.name(), new Bytes((byte) 0, RowKeyV1.encode(id))));
                    sources.put(branch.name(), row);
                    expand(view, fact, sources, path, stage);
                    sources.remove(branch.name());
                    path.removeLast();
                }
            });
        }
        if (!found[0] && alias.kind() == JoinKind.LEFT) {
            path.add(new Match(alias.name(), null));
            expand(view, fact, sources, path, stage);
            path.removeLast();
        }
    }

    private static Branch firstMatch(Alias alias, Map<String, Object> fact, Map<String, Object> row) {
        for (var branch : alias.branches()) if (branch.matches(fact, row)) return branch;
        return null;
    }

    private static Map<String, Object> predicate(Branch branch, SrsReplicaRows rows, Map<String, Object> fact) {
        var values = new LinkedHashMap<String, Object>();
        boolean exact = true;
        for (var pair : branch.pairs()) {
            var value = ConvertedValue.unwrap(fact.get(pair.left().column()));
            if (value == null) return null;
            // A source ObjectId can also be exposed as hexadecimal text. Decimal and binary
            // representations may differ on the wire. Use a covering identity scan in that case.
            exact &= value instanceof Boolean || value instanceof String text && !text.matches("[0-9a-fA-F]{24}")
                    || value instanceof Integer || value instanceof Short || value instanceof Byte;
            values.put(rows.lookupField(pair.right().column()), value);
        }
        return exact ? values : Map.of();
    }

    private static Object project(Object value, TapstateType type) {
        var raw = value;
        // Peel the scalar wrappers without discarding the origins of document members.
        while (raw instanceof ConvertedValue inner) raw = inner.value();
        if (type == TapstateType.INT64 && SourceNumbers.preserveInteger(raw)) return value;
        if (!(value instanceof ConvertedValue carrier)) return Expressions.coerce(value, type);
        var projected = Expressions.coerce(raw, type);
        // Legacy documents only carry leaf origins. Typed containers also need their outer reverse codec.
        if (carrier.valueKind() == null && (raw instanceof Map<?, ?> || raw instanceof List<?>)) return projected;
        return raw.equals(projected) ? carrier : projected;
    }

    private static boolean nonFinite(Number value) {
        return value instanceof Double d && !Double.isFinite(d) || value instanceof Float f && !Float.isFinite(f);
    }

    // Use the same logical leaves for association predicates and reverse references.
    private static Object logical(Object value) {
        if (value instanceof ConvertedValue carrier) return logical(carrier.value());
        if (value instanceof Map<?, ?> map) {
            var result = new LinkedHashMap<Object, Object>();
            map.forEach((key, item) -> result.put(key, logical(item)));
            return result;
        }
        if (value instanceof List<?> list) return list.stream().map(JoinReplicaMatches::logical).toList();
        if (value instanceof Object[] array) return java.util.Arrays.stream(array).map(JoinReplicaMatches::logical).toList();
        if (value instanceof Number number && nonFinite(number)) return number.doubleValue();
        if (value instanceof Number) return ((BigDecimal) Expressions.coerce(value, TapstateType.DECIMAL)).stripTrailingZeros();
        if (value instanceof byte[] bytes) return new Bytes((byte) 0, bytes);
        return value;
    }

    private static Map<String, Map<String, Object>> logicalRows(Map<String, Map<String, Object>> sources) {
        var result = new LinkedHashMap<String, Map<String, Object>>();
        sources.forEach((alias, row) -> result.put(alias, ConvertedValue.unwrapRow(row)));
        return result;
    }
}
