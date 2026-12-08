package io.tapstate.e2e;

import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Sorts;
import io.tapstate.e2e.benchmark.SourceInspector;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.BsonValue;

/** Computes expected target identities and contents from source BSON, apart from the DSL and engine. */
final class BenchmarkOperatorOracle {
    private BenchmarkOperatorOracle() {
    }

    static Map<String, BsonDocument> expected(String scenario, Map<String, List<BsonDocument>> source) {
        var result = new LinkedHashMap<String, BsonDocument>();
        switch (scenario) {
            case "map-basic", "filter-basic", "js-basic", "mixed-double-map" -> source.get("records").forEach(row -> {
                var projected = projectSingleInputRow(scenario, row);
                if (projected != null) put(result, key(row, "_id"), projected);
            });
            case "unwind-basic" -> source.get("parents").forEach(parent -> {
                var items = unwindItems(parent);
                for (int index = 0; index < items.size(); index++) {
                    var expanded = unwindRow(parent, items.get(index).asDocument(), index);
                    put(result, unwindKey(expanded), expanded);
                }
            });
            case "union-basic" -> source.forEach((table, rows) ->
                    rows.forEach(row -> put(result, table + "/" + key(row, "_id"), row)));
            case "join-basic", "join-hot-update", "join-steady-state", "join-lifecycle-release",
                    "join-rekey", "join-composite-key", "join-late-dimension" ->
                    join(source, result, scenario.equals("join-composite-key"));
            case "nest-basic", "nest-child-update", "nest-fanout" -> {
                var children = new HashMap<Long, List<BsonValue>>();
                for (var row : source.get("children")) {
                    children.computeIfAbsent(number(row, "root_id"), ignored -> new ArrayList<>()).add(row);
                }
                for (var root : source.get("roots")) {
                    var document = root.clone();
                    document.put("children", new BsonArray(children.getOrDefault(number(root, "_id"), List.of())));
                    put(result, key(root, "_id"), document);
                }
            }
            default -> throw new AssertionError(scenario);
        }
        return result;
    }

    private record JoinKey(long customer, long tenant) {}

    private static void join(Map<String, List<BsonDocument>> source, Map<String, BsonDocument> result, boolean compound) {
        var byKey = new HashMap<JoinKey, BsonDocument>();
        source.get("dimensions").forEach(row -> {
            var dimensionKey = new JoinKey(number(row, compound ? "customer_id" : "_id"),
                    compound ? number(row, "tenant_id") : 0);
            if (byKey.putIfAbsent(dimensionKey, row) != null) {
                throw new IllegalArgumentException("Join benchmark dimensions have duplicate keys: " + dimensionKey);
            }
        });
        for (var fact : source.get("facts")) {
            var factKey = new JoinKey(number(fact, "dimension_id"), compound ? number(fact, "tenant_id") : 0);
            var dimension = byKey.get(factKey);
            if (dimension == null) {
                continue;
            }
            var output = new BsonDocument("_id", fact.get("_id")).append("dimension_id", fact.get("dimension_id"))
                    .append("fact_value", fact.get("payload")).append("dimension_value", dimension.get("score"));
            if (compound) {
                output.put("tenant_id", fact.get("tenant_id"));
            }
            put(result, key(fact, "_id"), output);
        }
    }

    static String difference(BenchmarkOperators operators, MongoDatabase database, Map<String, BsonDocument> expected) {
        String unexpected = unexpectedTarget(operators, database);
        if (unexpected != null) return unexpected;
        var seen = new java.util.HashSet<String>();
        for (String table : operators.targets()) {
            try (var cursor = database.getCollection(table, BsonDocument.class).find().cursor()) {
                while (cursor.hasNext()) {
                    var actual = cursor.next();
                    String identity = targetIdentity(operators.scenario, table, actual);
                    if (!seen.add(identity)) {
                        return "Duplicated target identity " + identity;
                    }
                    BsonDocument reference = expected.get(identity);
                    if (reference == null || !equivalent(reference, actual)) {
                        return "Target identity " + identity + " differs"
                                + System.lineSeparator() + "Expected " + reference
                                + System.lineSeparator() + "Actual " + actual;
                    }
                }
            }
        }
        return seen.size() == expected.size() ? null
                : "Target row count " + seen.size() + " differs from " + expected.size() + " in " + operators.targets();
    }

    private static String unexpectedTarget(BenchmarkOperators operators, MongoDatabase database) {
        for (String table : database.listCollectionNames()) {
            if (!operators.targets().contains(table)
                    && database.getCollection(table, BsonDocument.class).find().first() != null) {
                return "Unexpected nonempty target collection " + table;
            }
        }
        return null;
    }

    static boolean streamsSnapshot(String scenario) {
        return switch (scenario) {
            case "map-basic", "filter-basic", "js-basic", "mixed-double-map", "unwind-basic", "union-basic" -> true;
            default -> false;
        };
    }

    static long snapshotOutputCount(BenchmarkOperators operators, Map<String, SourceInspector.Table> inputs) {
        String scenario = operators.scenario;
        if (scenario.equals("union-basic")) {
            return operators.sources().stream().mapToLong(table -> inputs.get(table).rows()).sum();
        }
        SourceInspector.Table input = inputs.get(operators.sources().getFirst());
        if (scenario.equals("unwind-basic")) {
            return input.arrayLengths().entrySet().stream()
                    .mapToLong(entry -> entry.getKey() * entry.getValue()).sum();
        }
        return snapshotOutputCount(scenario, input.firstKey(), input.rows());
    }

    static long snapshotOutputCount(String scenario, long firstKey, long inputRows) {
        // Source inspection has already verified that these keys are consecutive.
        if (scenario.equals("js-basic") || scenario.equals("map-basic")) return inputRows;
        return inputRows / 2 + (inputRows % 2 != 0 && evenKey(firstKey) ? 1 : 0);
    }

    static String difference(BenchmarkOperators operators, MongoDatabase source, MongoDatabase target) {
        String unexpected = unexpectedTarget(operators, target);
        if (unexpected != null) return unexpected;
        boolean unwind = operators.scenario.equals("unwind-basic");
        for (String table : operators.sources()) {
            FindIterable<BsonDocument> outputRows = target.getCollection(table, BsonDocument.class).find();
            if (unwind) {
                outputRows.sort(Sorts.ascending(BenchmarkOperators.PARENT, BenchmarkOperators.ORDINAL)).allowDiskUse(true);
            } else {
                outputRows.sort(Sorts.ascending("_id"));
            }
            try (var input = source.getCollection(table, BsonDocument.class).find().sort(Sorts.ascending("_id")).cursor();
                    var output = outputRows.cursor()) {
                String difference = unwind ? differenceUnwind(input, output) : difference(operators.scenario, input, output);
                if (difference != null) return "Target collection " + table + ": " + difference;
            }
        }
        return null;
    }

    static String difference(String scenario, Iterator<BsonDocument> source, Iterator<BsonDocument> target) {
        while (source.hasNext()) {
            BsonDocument expected = projectSingleInputRow(scenario, source.next());
            if (expected == null) continue;
            BsonDocument actual = target.hasNext() ? target.next() : null;
            if (!equivalent(expected, actual)) {
                return "Target identity " + key(expected, "_id") + " differs"
                        + System.lineSeparator() + "Expected " + expected
                        + System.lineSeparator() + "Actual " + actual;
            }
        }
        return target.hasNext() ? "Unexpected target identity " + key(target.next(), "_id") : null;
    }

    static String differenceUnwind(Iterator<BsonDocument> source, Iterator<BsonDocument> target) {
        while (source.hasNext()) {
            var parent = source.next();
            var items = unwindItems(parent);
            for (int index = 0; index < items.size(); index++) {
                var expected = unwindRow(parent, items.get(index).asDocument(), index);
                BsonDocument actual = target.hasNext() ? target.next() : null;
                if (actual != null) actual.remove("_id");
                if (!equivalent(expected, actual)) {
                    return "Expanded target identity " + unwindKey(expected) + " differs"
                            + System.lineSeparator() + "Expected " + expected
                            + System.lineSeparator() + "Actual " + actual;
                }
            }
        }
        return target.hasNext() ? "Unexpected expanded target identity " + unwindKey(target.next()) : null;
    }

    private static List<BsonValue> unwindItems(BsonDocument parent) {
        var items = parent.get("items");
        return items == null || items.isNull() ? List.of() : items.asArray().getValues();
    }

    private static BsonDocument unwindRow(BsonDocument parent, BsonDocument element, int ordinal) {
        var expanded = parent.clone();
        expanded.remove("_id");
        expanded.put("items", element);
        expanded.put("k", element.get("k"));
        expanded.put(BenchmarkOperators.PARENT, parent.get("_id"));
        expanded.put(BenchmarkOperators.ORDINAL, new BsonInt64(ordinal));
        return expanded;
    }

    private static BsonDocument projectSingleInputRow(String scenario, BsonDocument row) {
        return switch (scenario) {
            case "map-basic" -> new BsonDocument("_id", row.get("_id"))
                    .append("payload", row.get("payload")).append("display_label", row.get("label"))
                    .append("marker", new BsonString("mapped"))
                    .append("adjusted_value", new BsonInt64(number(row, "value") + 1));
            case "filter-basic" -> even(row) ? row : null;
            case "union-basic" -> row;
            case "js-basic" -> script(row, number(row, "value") + 7);
            case "mixed-double-map" -> even(row) ? script(row, (number(row, "value") + 1) * 2) : null;
            default -> throw new AssertionError(scenario);
        };
    }

    static Map<String, BsonDocument> aggregate(List<BsonDocument> rows, int groupCount) {
        var groups = new LinkedHashMap<Integer, GroupTotals>();
        for (var row : rows) {
            int group = Math.floorMod(number(row, "_id"), groupCount);
            groups.merge(group, new GroupTotals(1, number(row, "value")),
                    (left, right) -> new GroupTotals(left.count() + right.count(), left.sum() + right.sum()));
        }
        var expected = new LinkedHashMap<String, BsonDocument>();
        groups.forEach((group, totals) -> expected.put(group.toString(),
                new BsonDocument("_id", new BsonInt64(group)).append("row_count", new BsonInt64(totals.count()))
                        .append("total_value", new BsonInt64(totals.sum()))));
        return expected;
    }

    private record GroupTotals(long count, long sum) {}

    private static String targetIdentity(String scenario, String table, BsonDocument actual) {
        return switch (scenario) {
            case "unwind-basic" -> {
                actual.remove("_id");
                yield unwindKey(actual);
            }
            case "union-basic" -> table + "/" + key(actual, "_id");
            default -> key(actual, "_id");
        };
    }

    private static String unwindKey(BsonDocument expanded) {
        return key(expanded, BenchmarkOperators.PARENT) + "/" + key(expanded, "k");
    }

    private static long number(BsonDocument row, String field) {
        return row.getNumber(field).longValue();
    }

    private static String key(BsonDocument row, String field) {
        BsonValue key = row.get(field);
        return key != null && key.isNumber() ? Long.toString(key.asNumber().longValue()) : String.valueOf(key);
    }

    private static boolean even(BsonDocument row) {
        return evenKey(number(row, "_id"));
    }

    static boolean evenKey(long key) {
        return key % 2 == 0;
    }

    private static BsonDocument script(BsonDocument source, long value) {
        var row = source.clone();
        row.put("value", new BsonInt64(value));
        row.put("label", new BsonString("js-" + source.getString("label").getValue()));
        return row;
    }

    private static void put(Map<String, BsonDocument> result, String key, BsonDocument value) {
        if (result.putIfAbsent(key, value) != null) {
            throw new IllegalStateException("Duplicate expected row identity " + key);
        }
    }

    static boolean equivalent(BsonValue expected, BsonValue actual) {
        if (expected == null || actual == null) {
            return expected == actual;
        }
        if (expected.isDecimal128() != actual.isDecimal128()) {
            return false;
        }
        if (expected.isNumber() && actual.isNumber()) {
            return expected.asNumber().decimal128Value().bigDecimalValue()
                    .compareTo(actual.asNumber().decimal128Value().bigDecimalValue()) == 0;
        }
        if (expected.isDocument() && actual.isDocument()) {
            var left = expected.asDocument();
            var right = actual.asDocument();
            return left.keySet().equals(right.keySet())
                    && left.entrySet().stream().allMatch(entry -> equivalent(entry.getValue(), right.get(entry.getKey())));
        }
        if (expected.isArray() && actual.isArray()) {
            var left = expected.asArray();
            var right = actual.asArray();
            if (left.size() != right.size()) {
                return false;
            }
            for (int index = 0; index < left.size(); index++) {
                if (!equivalent(left.get(index), right.get(index))) {
                    return false;
                }
            }
            return true;
        }
        return expected.equals(actual);
    }
}
