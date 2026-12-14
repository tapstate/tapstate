package io.tapstate.app;

import io.tapstate.core.common.TapstateType;
import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.sql.Expressions;
import io.tapstate.core.sql.JoinKind;
import io.tapstate.core.sql.JoinPlan;
import io.tapstate.core.sql.JoinTree;
import io.tapstate.runtime.srs.RowKeyV1;
import io.tapstate.runtime.srs.SrsReplicaRows;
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
    record Dimension(Table table, SrsReplicaRows rows) {}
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
    private final SrsReplicaScan store;
    private final SrsReplicaScan.Budget budget;
    private final List<Alias> aliases = new ArrayList<>();
    private final Set<Index> indexes = new LinkedHashSet<>();

    JoinReplicaMatches(JoinPlan plan, Map<String, Dimension> dimensions,
            SrsReplicaScan store, SrsReplicaScan.Budget budget) {
        this.plan = plan;
        this.store = store;
        this.budget = budget;
        collect(plan.from(), dimensions);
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

    boolean prepare() {
        return indexes.stream().allMatch(store::prepare);
    }

    /** Alias-specific reverse references include every matchable branch, including current misses. */
    Map<String, String> references(Map<String, Object> row, boolean dimension) {
        var keys = new LinkedHashMap<String, String>();
        if (row == null) return keys;
        for (var alias : aliases) {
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

    // A connector can return a different numeric carrier for the same projected value.
    // Preserve the exact preimage when the declared SQL type would round or truncate it.
    Map<String, Object> peerImage(Map<String, Object> stored) {
        var image = new LinkedHashMap<>(stored);
        for (var field : plan.outputFields()) {
            if (stored.get(field.name()) instanceof Number original
                    && Expressions.coerce(original, field.type()) instanceof Number converted
                    && new BigDecimal(original.toString()).compareTo(new BigDecimal(converted.toString())) == 0) {
                image.put(field.name(), converted);
            }
        }
        return image;
    }

    boolean enumerate(Map<String, Object> fact, Consumer<Result> stage) {
        var sources = new LinkedHashMap<String, Map<String, Object>>();
        sources.put(plan.factSource().name(), unwrap(fact));
        return store.snapshot(indexes, view -> expand(view, fact, sources, new ArrayList<>(), stage));
    }

    private void expand(SrsReplicaScan.View view, Map<String, Object> fact,
            Map<String, Map<String, Object>> sources, List<Match> path, Consumer<Result> stage) {
        if (path.size() == aliases.size()) {
            var row = new LinkedHashMap<String, Object>();
            for (var field : plan.outputFields()) {
                row.put(field.name(), Expressions.coerce(Expressions.evaluate(field.from(), sources), field.type()));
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
                    sources.put(branch.name(), unwrap(row));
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

    private static Object logical(Object raw) {
        var value = ConvertedValue.unwrap(raw);
        if (value instanceof Number) return ((BigDecimal) Expressions.coerce(value, TapstateType.DECIMAL)).stripTrailingZeros();
        if (value instanceof byte[] bytes) return new Bytes((byte) 0, bytes);
        return value;
    }

    private static Map<String, Object> unwrap(Map<String, Object> row) {
        var result = new LinkedHashMap<String, Object>();
        row.forEach((key, value) -> result.put(key, ConvertedValue.unwrap(value)));
        return result;
    }
}
