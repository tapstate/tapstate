package io.tapstate.adapters.pdk;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.spi.sink.TargetKeyConstraints;
import io.tapstate.spi.sink.TargetTable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Reads the complete target catalog without relying on the portable index projection. */
final class PdkSinkKeyConstraints {
    private static final String PARAM_CONNECTOR = "connector";
    private static final String PARAM_TABLE = "table";
    private static final String PARAM_DETAIL = "detail";

    private PdkSinkKeyConstraints() { }

    /**
     * At first adoption only (skipped on later starts once the table records a {@code READY}
     * preparation receipt). A unique MongoDB index can contain both {@code "42"} and the integer
     * {@code 42}; checking this executes a synchronous {@code $expr} scan with {@code $limit: 1}
     * over existing documents, so first-adoption startup latency scales with pre-populated
     * collection size when all stored keys are valid.
     */
    static void verifyStoredKeys(PdkConnector connector, List<TargetTable> existing,
            PdkSinkPreparations preparations) throws Throwable {
        if (existing.isEmpty()) return;
        Set<String> ready = preparations == null ? Set.of() : preparations.readyTables(existing);
        for (var target : existing) {
            if (ready.contains(target.name())) continue;
            var valid = new ArrayList<Map<String, Object>>();
            for (var field : target.fields()) {
                if (!target.matchFields().contains(field.name())) continue;
                var allowed = switch (field.inferredType()) {
                    case INT64 -> List.of("int", "long");
                    case STRING -> List.of("string");
                    case null, default -> throw new TapstateException(ConnectorError.TARGET_IDENTITY_CHECK_FAILED,
                            Map.of(PARAM_CONNECTOR, connector.connectorId(), PARAM_TABLE, target.name(),
                                    PARAM_DETAIL, "unsupported match_fields type for field " + field.name()), null);
                };
                valid.add(Map.of("$in", List.of(Map.of("$type", "$" + field.name()), allowed)));
            }
            // Return only a count. The facet distinguishes a valid empty result from a missing reply.
            var pipeline = List.of(Map.of("$match", Map.of("$expr", Map.of("$not", List.of(Map.of("$and", valid))))),
                    Map.of("$limit", 1), Map.of("$facet", Map.of("invalid", List.of(Map.of("$count", "n")))));
            var rows = PdkIdentityIndexes.execute(connector, "aggregate",
                    Map.of("collection", target.name(), "pipeline", pipeline));
            if (rows.size() != 1 || !(rows.getFirst().get("invalid") instanceof List<?> invalid) || !invalid.isEmpty()) {
                throw new TapstateException(ConnectorError.TARGET_IDENTITY_CHECK_FAILED,
                        Map.of(PARAM_CONNECTOR, connector.connectorId(), PARAM_TABLE, target.name(),
                                PARAM_DETAIL, "cannot verify stored BSON types for match_fields " + target.matchFields()), null);
            }
        }
    }

    /** Check all selected existing collections before preparation can clear or index any collection. */
    static Set<String> checkExisting(PdkConnector connector, Map<String, TargetTable> targets,
            Map<String, java.util.function.Consumer<TargetKeyConstraints>> checks,
            PdkSinkPreparations preparations, boolean previouslyVerified) throws Throwable {
        return checkExisting(connector, targets, checks, preparations, previouslyVerified, null);
    }

    /** Rejects MongoDB match-field names containing dots, leading $, or NUL for both unique and non-unique keys. */
    static void validateMatchFieldNames(String connectorId, TargetTable target) {
        if (target != null && target.matchFields() != null
                && PdkTargetIdentityPlanner.hasFlexibleColumns(connectorId)
                && !target.matchFields().stream().allMatch(MongoIdentityKeys::validFieldName)) {
            throw new TapstateException(ConnectorError.TARGET_IDENTITY_CHECK_FAILED,
                    Map.of(PARAM_CONNECTOR, connectorId, PARAM_TABLE, target.name(),
                            PARAM_DETAIL, "match_fields must name top-level MongoDB fields without dots, leading $ or NUL"), null);
        }
    }

    /** Check all selected existing collections before preparation can clear or index any collection. */
    static Set<String> checkExisting(PdkConnector connector, Map<String, TargetTable> targets,
            Map<String, java.util.function.Consumer<TargetKeyConstraints>> checks,
            PdkSinkPreparations preparations, boolean previouslyVerified,
            MongoCatalogFallback fallback) throws Throwable {
        Set<String> missing = new HashSet<>();
        for (String stream : checks.keySet()) {
            var target = targets.get(stream);
            String table = target.name();
            validateMatchFieldNames(connector.connectorId(), target);
            if (table.startsWith("system.")) throw new IllegalArgumentException("reserved target collection " + table);
            missing.add(table);
        }
        var names = connector.functions().getGetTableNamesFunction();
        if (names != null) {
            connector.requireActive();
            names.tableNames(connector.context(), 1000, missing::removeAll);
        } else if (PdkTargetIdentityPlanner.hasFlexibleColumns(connector.connectorId())) {
            throw new IllegalStateException("target collection metadata is unavailable");
        } else {
            List<io.tapdata.entity.schema.TapTable> discovered = new ArrayList<>();
            connector.requireActive();
            connector.connector().discoverSchema(connector.context(), List.copyOf(missing), 1, discovered::addAll);
            discovered.forEach(table -> missing.remove(table.getId()));
        }
        // Creating an index can implicitly recreate a dropped collection without its historical rows.
        // Check the entire missing set before issuing any preparation writes. Deferred targets are
        // not created during VERIFY, so they are only lost on FINISH if they already hold a READY receipt.
        Set<String> eagerTables = new HashSet<>();
        for (var target : targets.values()) {
            if (!target.hasDeferredDecimal()) eagerTables.add(target.name());
        }
        Set<String> lost = new HashSet<>();
        if (previouslyVerified) {
            for (String table : missing) {
                if (eagerTables.contains(table)) lost.add(table);
            }
        }
        if (!missing.isEmpty() && preparations != null) {
            lost.addAll(preparations.readyTables(checks.keySet().stream().map(targets::get)
                    .filter(target -> missing.contains(target.name())).toList()));
        }
        if (!lost.isEmpty()) {
            throw new TapstateException(ConnectorError.TARGET_IDENTITY_CHECK_FAILED,
                    Map.of(PARAM_CONNECTOR, connector.connectorId(), PARAM_TABLE, lost.iterator().next(),
                            PARAM_DETAIL, "previously prepared target collection is missing"), null);
        }
        checkCatalogs(connector, targets, checks, table -> !missing.contains(table), fallback);
        return Set.copyOf(missing);
    }

    /** Verifies a deferred selected-key collection right after write-time preparation creates it. */
    static void verifyDeferredSelectedTarget(PdkConnector connector, TargetTable target,
            MongoCatalogFallback fallback) throws Throwable {
        connector.requireActive();
        var constraints = mongo(readCatalog(connector, target.name(), fallback), target);
        connector.requireActive();
        List<String> columns = target.matchFields();
        Set<String> selected = Set.copyOf(columns);
        boolean proven = constraints.exactScalarEquality()
                && constraints.provesTableWideUniqueness()
                && columns.stream().allMatch(column -> {
                    var type = constraints.fieldTypes().get(column);
                    return type == TapstateType.INT64 || type == TapstateType.STRING;
                })
                && constraints.uniqueKeys().stream()
                        .anyMatch(key -> key.size() == columns.size() && Set.copyOf(key).equals(selected));
        if (!proven) {
            throw new TapstateException(ConnectorError.TARGET_IDENTITY_CHECK_FAILED,
                    Map.of(PARAM_CONNECTOR, connector.connectorId(), PARAM_TABLE, target.name(),
                            PARAM_DETAIL, "cannot verify target unique index for match_fields " + columns), null);
        }
    }

    static void checkCatalogs(PdkConnector connector, Map<String, TargetTable> targets,
            Map<String, java.util.function.Consumer<TargetKeyConstraints>> checks,
            java.util.function.Predicate<String> include) throws Throwable {
        checkCatalogs(connector, targets, checks, include, null);
    }

    static void checkCatalogs(PdkConnector connector, Map<String, TargetTable> targets,
            Map<String, java.util.function.Consumer<TargetKeyConstraints>> checks,
            java.util.function.Predicate<String> include, MongoCatalogFallback fallback) throws Throwable {
        var cache = new java.util.HashMap<String, Object>();
        for (var entry : checks.entrySet()) {
            var target = targets.get(entry.getKey());
            if (!include.test(target.name())) continue;
            entry.getValue().accept(inspect(connector, target, cache, fallback));
        }
        connector.requireActive();
    }

    @SuppressWarnings("unchecked")
    static TargetKeyConstraints inspect(PdkConnector connector, TargetTable target,
            Map<String, Object> cache, MongoCatalogFallback fallback) throws Throwable {
        String connectorId = connector.connectorId();
        if (PdkTargetIdentityPlanner.hasFlexibleColumns(connectorId)) {
            var rows = (List<Map<Object, Object>>) cache.get(target.name());
            if (rows == null) {
                connector.requireActive();
                rows = readCatalog(connector, target.name(), fallback);
                cache.put(target.name(), rows);
            }
            return mongo(rows, target);
        }
        if (PdkIdentityIndexes.supports(connectorId)) {
            var evidence = (PdkIdentityIndexes.Evidence) cache.get(target.name());
            if (evidence == null) {
                connector.requireActive();
                evidence = PdkIdentityIndexes.read(connector, target.name());
                cache.put(target.name(), evidence);
            }
            return relational(evidence, target);
        }
        return TargetKeyConstraints.unknown();
    }

    /** A complete empty unique-index set is valid evidence for a counted destination. */
    static TargetKeyConstraints joinConstraints(PdkConnector connector, TargetTable target,
            MongoCatalogFallback fallback) throws Throwable {
        connector.requireActive();
        if (!PdkIdentityIndexes.supports(connector.connectorId()))
            return inspect(connector, target, new java.util.HashMap<>(), fallback);
        var catalog = PdkIdentityIndexes.read(connector, target.name(), true);
        if (catalog.opaqueUniqueConstraints()) return TargetKeyConstraints.unknown();
        return new TargetKeyConstraints(catalog.keys(), true, false, Map.of(), true);
    }

    static TargetKeyConstraints relational(PdkIdentityIndexes.Evidence evidence, TargetTable target) {
        List<String> selected = target.matchFields();
        if (evidence == null || evidence.keys().isEmpty() || selected == null) {
            return TargetKeyConstraints.unknown();
        }
        var fields = new java.util.HashMap<String, TapstateType>();
        for (var field : target.fields()) {
            if (selected.contains(field.name())) {
                if (field.inferredType() != TapstateType.INT64 && field.inferredType() != TapstateType.STRING) {
                    return TargetKeyConstraints.unknown();
                }
                fields.put(field.name(), field.inferredType());
            }
        }
        return new TargetKeyConstraints(evidence.keys(), true, false, fields, true);
    }

    static List<Map<Object, Object>> readCatalog(PdkConnector connector, String table) throws Throwable {
        return readCatalog(connector, table, null);
    }

    static List<Map<Object, Object>> readCatalog(PdkConnector connector, String table,
            MongoCatalogFallback fallback) throws Throwable {
        if (!Set.of("mongodb", "mongodb-atlas", "aliyun-db-mongodb", "tencent-db-mongodb")
                .contains(connector.connectorId())) return List.of();
        try {
            return PdkIdentityIndexes.execute(connector, "aggregate", Map.of("collection", table,
                    "pipeline", List.of(Map.of("$listCatalog", Map.of()),
                            Map.of("$project", Map.of("_id", 0, "metadata", "$md", "shardFieldType", Map.of("$type", "$shard"))))));
        } catch (Throwable failure) {
            if (failure instanceof Error || failure instanceof InterruptedException || failure instanceof TapstateException) {
                throw failure;
            }
            if (fallback != null && isCatalogCommandRestricted(failure)) {
                connector.requireActive();
                var settings = connector.context() == null ? null : connector.context().getConnectionConfig();
                List<Map<Object, Object>> rows = fallback.read(settings == null ? Map.of() : settings, table);
                connector.requireActive();
                return rows == null ? List.of() : rows;
            }
            throw failure;
        }
    }

    /**
     * Identifies server-side rejections of {@code $listCatalog} (managed tier command restrictions,
     * unauthorized roles, or servers without the stage) across isolated connector classloader causes.
     */
    static boolean isCatalogCommandRestricted(Throwable failure) {
        if (failure == null || failure instanceof TapstateException) return false;
        var seen = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<Throwable, Boolean>());
        Throwable current = failure;
        for (int depth = 0; current != null && depth < 16 && seen.add(current); depth++) {
            Integer code = reflectiveErrorCode(current);
            String message = current.getMessage();
            String lower = message == null ? "" : message.toLowerCase(java.util.Locale.ROOT);
            if (code != null) {
                if (code == 13 || code == 59 || code == 40324) return true;
                if (code == 8000 && (lower.contains("listcatalog") || lower.contains("not allowed")
                        || lower.contains("not authorized") || lower.contains("unauthorized"))) {
                    return true;
                }
            }
            if (lower.contains("listcatalog") && (lower.contains("not allowed") || lower.contains("not authorized")
                    || lower.contains("unauthorized") || lower.contains("unrecognized")
                    || lower.contains("not supported") || lower.contains("not enabled")
                    || lower.contains("atlaserror") || lower.contains("8000"))) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static Integer reflectiveErrorCode(Throwable cause) {
        try {
            var method = cause.getClass().getMethod("getErrorCode");
            if (method.getParameterCount() == 0 && method.invoke(cause) instanceof Number number) {
                return number.intValue();
            }
        } catch (ReflectiveOperationException ignored) {
            // Non-driver exception types carry no numeric error code.
        }
        return null;
    }

    static TargetKeyConstraints inspectPrimaryOnly(PdkConnector connector, TargetTable target, String key)
            throws Throwable {
        var rows = PdkIdentityIndexes.execute(connector, "aggregate", Map.of("collection", target.name(),
                "pipeline", List.of(Map.of("$indexStats", Map.of()))));
        return observedPrimaryOnly(rows, key);
    }

    static TargetKeyConstraints observedPrimaryOnly(List<? extends Map<?, ?>> rows, String key) {
        if (rows.size() != 1 || !(rows.getFirst().get("spec") instanceof Map<?, ?> spec)
                || !(spec.get("key") instanceof Map<?, ?> fields) || fields.size() != 1
                || !"_id_".equals(spec.get("name")) || !"_id_".equals(rows.getFirst().get("name"))
                || !(fields.get(key) instanceof Number order) || order.doubleValue() != 1
                || spec.containsKey("partialFilterExpression") || Boolean.TRUE.equals(spec.get("sparse"))
                || Boolean.TRUE.equals(spec.get("prepareUnique")) || Boolean.FALSE.equals(spec.get("unique"))) {
            return TargetKeyConstraints.unknown();
        }
        // The physical key set is known. This catalog does not attest to scalar equality semantics.
        return new TargetKeyConstraints(List.of(List.of(key)), false, false, Map.of());
    }

    static TargetKeyConstraints mongo(List<? extends Map<?, ?>> rows, TargetTable target) {
        if (rows.size() != 1 || !(rows.getFirst().get("metadata") instanceof Map<?, ?> metadata)
                || !(metadata.get("options") instanceof Map<?, ?> options)
                || !simpleCollation(options.get("collation"))
                || !(metadata.get("indexes") instanceof List<?> indexes) || indexes.isEmpty()) {
            return TargetKeyConstraints.unknown();
        }
        List<List<String>> keys = new ArrayList<>();
        Set<String> names = new HashSet<>();
        boolean identity = false;
        for (Object item : indexes) {
            if (!(item instanceof Map<?, ?> index) || !Boolean.TRUE.equals(index.get("ready"))
                    || !(index.get("spec") instanceof Map<?, ?> spec)
                    || !(spec.get("name") instanceof String name) || !names.add(name)) {
                return TargetKeyConstraints.unknown();
            }
            if (Boolean.TRUE.equals(spec.get("prepareUnique"))
                    || spec.containsKey("unique") && !(spec.get("unique") instanceof Boolean)) {
                return TargetKeyConstraints.unknown();
            }
            if (!name.equals("_id_") && !Boolean.TRUE.equals(spec.get("unique"))) continue;
            // A scalar query can match an array element in a multikey index.
            if (!Boolean.FALSE.equals(index.get("multikey"))
                    || Boolean.TRUE.equals(spec.get("sparse")) || spec.containsKey("partialFilterExpression")
                    || !simpleCollation(spec.get("collation"))
                    || !(spec.get("key") instanceof Map<?, ?> fields) || fields.isEmpty()) {
                return TargetKeyConstraints.unknown();
            }
            List<String> columns = new ArrayList<>();
            for (var field : fields.entrySet()) {
                if (!(field.getKey() instanceof String column) || column.isBlank() || column.contains(".")
                        || !(field.getValue() instanceof Number direction)
                        || direction.doubleValue() != 1 && direction.doubleValue() != -1) {
                    return TargetKeyConstraints.unknown();
                }
                columns.add(column);
            }
            if (name.equals("_id_")) {
                if (!columns.equals(List.of("_id"))) return TargetKeyConstraints.unknown();
                identity = true;
            }
            keys.add(List.copyOf(columns));
        }
        if (!identity) return TargetKeyConstraints.unknown();
        boolean generated = target.fields().stream().noneMatch(field -> field.name().equals("_id"));
        var guarded = new HashSet<String>();
        if (target.matchFields() != null) guarded.addAll(target.matchFields());
        target.fields().stream().filter(io.tapstate.spi.sink.TargetField::primaryKey)
                .forEach(field -> guarded.add(field.name()));
        target.indexes().stream().filter(io.tapstate.spi.sink.TargetIndex::unique)
                .forEach(index -> guarded.addAll(index.fields()));
        for (var columns : keys) {
            if (generated && columns.equals(List.of("_id"))) continue;
            // Explicit routing takes its secondary claims from this catalog, including unique
            // indexes created only on the destination. Legacy routing uses the declared keys.
            if (target.matchFields() != null) guarded.addAll(columns);
            else if (!guarded.containsAll(columns)) return TargetKeyConstraints.unknown();
        }
        var fields = new java.util.HashMap<String, TapstateType>();
        for (var field : target.fields()) {
            if (guarded.contains(field.name())) {
                if (field.inferredType() != TapstateType.INT64 && field.inferredType() != TapstateType.STRING)
                    return TargetKeyConstraints.unknown();
                fields.put(field.name(), field.inferredType());
            }
        }
        if (target.matchFields() != null && !fields.keySet().containsAll(guarded)) return TargetKeyConstraints.unknown();
        // On a sharded deployment ($listCatalog on mongos or a shardsvr), the server adds a
        // top-level string "shard" field even before ranges split across multiple shards.
        // Reject whenever "shard" is present (top-level or nested under metadata) so shard-local
        // unique indexes are never claimed as table-wide unique.
        boolean tableWide = "missing".equals(rows.getFirst().get("shardFieldType"))
                && !metadata.containsKey("shard");
        return new TargetKeyConstraints(keys, true, generated, fields, tableWide);
    }

    private static boolean simpleCollation(Object value) {
        return value == null || value instanceof Map<?, ?> collation && "simple".equals(collation.get("locale"));
    }
}
