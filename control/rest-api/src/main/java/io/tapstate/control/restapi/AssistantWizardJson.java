package io.tapstate.control.restapi;

import io.tapstate.control.core.PipelineDraftCompiler;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Explicit translation between the Builder view and durable Wizard wire shapes. */
final class AssistantWizardJson {
    private static final String OUTPUT = "output";
    private static final String CONFIG = "config";
    private static final String SOURCE = "source";
    private static final String SOURCE_ID = "sourceId";
    private static final String SOURCE_NODE_CONFIGS = "sourceNodeConfigs";
    private static final String TABLE = "table";
    private static final String PRIMARY_KEY = "primaryKey";
    private static final String TRANSFORMS = "transforms";
    private static final String ROOT_TRANSFORMS = "root.transforms";
    private static final String RELATIONS = "relations";
    private static final String CHILDREN = "children";
    private static final String CHILDREN_SUFFIX = ".children";
    private static final String PRE_TRANSFORMS = "preTransforms";
    private static final String FLATTEN = "flatten";
    private static final String SUB_ARRAY = "sub_array";
    private static final String SUB_DOC = "sub_doc";
    private static final String SUB_ROLLUP = "sub_rollup";
    private static final String ARRAY_SHAPE = "array";
    private static final String OBJECT_SHAPE = "object";
    private static final String ROLLUP = "rollup";
    private static final String SHAPE = "shape";
    private static final String PATH = "path";
    private static final String RELATION = "relation";
    private static final String TRACK_KEY_CHANGES = "trackKeyChanges";
    private static final String ARRAY_KEY = "arrayKey";
    private static final String CHILD_FIELD = "childField";
    private static final String PARENT_KEY = "parentKey";
    private static final String PARENT_FIELD = "parentField";
    private static final String CONDITIONS = "conditions";
    private static final String CHILD_KEY = "childKey";
    private static final String FIELDS = "fields";
    private static final String SOFT_DELETE = "softDelete";
    private static final String OR_ON = "orOn";
    private static final String UNION = "union";
    private static final String DESTINATION_ON_FULL_LOAD = "destinationOnFullLoad";
    private static final String ON_FULL_LOAD = "onFullLoad";
    private static final String ON_FULL_LOAD_SNAKE = "on_full_load";
    private static final String DESTINATION_MATCH_FIELDS = "destinationMatchFields";
    private static final String DESTINATION_MATCH_FIELDS_BY_TABLE = "destinationMatchFieldsByTable";
    private static final String MATCH_FIELDS = "matchFields";
    private static final String MATCH_FIELDS_SNAKE = "match_fields";
    private static final String MATCH_FIELDS_BY_TABLE = "matchFieldsByTable";
    private static final String MATCH_FIELDS_BY_TABLE_SNAKE = "match_fields_by_table";
    private static final String DESTINATION_CREATE_MATCH_INDEX = "destinationCreateMatchIndex";
    private static final String CREATE_MATCH_INDEX = "createMatchIndex";
    private static final String CREATE_MATCH_INDEX_SNAKE = "create_match_index";
    private AssistantWizardJson() { }
    static void validateViewShape(Map<String, Object> view) {
        requireList(view, RELATIONS, RELATIONS);
        requireList(view, TRANSFORMS, TRANSFORMS);
        validateDestinationOnFullLoad(view);
        validateDestinationMatchFields(view);
        validateDestinationMatchFieldsByTable(view);
        validateDestinationCreateMatchIndex(view);
        Map<String, Object> root = requireObject(view.get("root"), "root");
        requireList(root, "keys", "root.keys");
        requireList(root, "columns", "root.columns");
        validateTransforms(requireList(root, TRANSFORMS, ROOT_TRANSFORMS), ROOT_TRANSFORMS);
        validateRelations(requireList(view, RELATIONS, RELATIONS), RELATIONS, 0, new int[1]);
        validateTransforms(requireList(view, TRANSFORMS, TRANSFORMS), TRANSFORMS);
    }

    private static void validateDestinationOnFullLoad(Map<String, Object> view) {
        Object raw = view.get(DESTINATION_ON_FULL_LOAD);
        if (raw == null) return;
        if (!(raw instanceof String policy) || !List.of("", "append", "clear", "fail").contains(policy)) {
            throw new InvalidField(DESTINATION_ON_FULL_LOAD, FieldRejection.UNSUPPORTED_POLICY);
        }
    }

    private static void validateDestinationMatchFields(Map<String, Object> view) {
        Object raw = view.get(DESTINATION_MATCH_FIELDS);
        if (raw == null) return;
        validateMatchFieldList(raw, DESTINATION_MATCH_FIELDS, true);
    }

    private static void validateDestinationMatchFieldsByTable(Map<String, Object> view) {
        Object raw = view.get(DESTINATION_MATCH_FIELDS_BY_TABLE);
        if (raw == null) return;
        if (!(raw instanceof Map<?, ?> tables)) {
            throw new InvalidField(DESTINATION_MATCH_FIELDS_BY_TABLE, FieldRejection.EXPECTED_OBJECT);
        }
        for (var entry : tables.entrySet()) {
            if (!(entry.getKey() instanceof String table) || table.isBlank()) {
                throw new InvalidField(DESTINATION_MATCH_FIELDS_BY_TABLE, FieldRejection.INVALID_TABLE_KEY);
            }
            validateMatchFieldList(entry.getValue(), DESTINATION_MATCH_FIELDS_BY_TABLE, false);
        }
    }

    private static void validateDestinationCreateMatchIndex(Map<String, Object> view) {
        Object raw = view.get(DESTINATION_CREATE_MATCH_INDEX);
        if (raw != null && !(raw instanceof Boolean)) {
            throw new InvalidField(DESTINATION_CREATE_MATCH_INDEX, FieldRejection.EXPECTED_BOOLEAN);
        }
    }

    private static void validateMatchFieldList(Object raw, String path, boolean allowEmpty) {
        if (!(raw instanceof List<?> fields)) {
            throw new InvalidField(path, FieldRejection.EXPECTED_ARRAY);
        }
        if (!allowEmpty && fields.isEmpty()) {
            throw new InvalidField(path, FieldRejection.EMPTY_ARRAY);
        }
        HashSet<String> seen = new HashSet<>();
        for (Object item : fields) {
            if (!(item instanceof String field) || field.isBlank() || !seen.add(field)) {
                throw new InvalidField(path, FieldRejection.INVALID_MATCH_FIELD);
            }
        }
    }

    private enum FieldRejection {
        UNSUPPORTED_POLICY("unsupported-policy", " must be append, clear, or fail."),
        EXPECTED_OBJECT("expected-object", " must be an object."),
        INVALID_TABLE_KEY("invalid-table-key", " must use nonblank table keys."),
        EXPECTED_ARRAY("expected-array", " must be an array."),
        EMPTY_ARRAY("empty-array", " must contain a nonempty match field array per table."),
        INVALID_MATCH_FIELD("invalid-match-field", " must contain unique, nonblank field names."),
        EXPECTED_BOOLEAN("expected-boolean", " must be a boolean."),
        RELATION_DEPTH_EXCEEDED("relation-depth-exceeded", " exceeds the maximum nesting depth."),
        TOO_MANY_RELATIONS("too-many-relations", " exceeds the maximum relation count."),
        INVALID_RELATION_TYPE("invalid-relation-type",
                " has an invalid relation kind; must be flatten, sub_array, sub_doc, or sub_rollup."),
        UNSUPPORTED_TRANSFORM_TYPE("unsupported-transform-type",
                " has an unsupported transform kind; must be filter, map, unwind, js, union, or aggregate."),
        INVALID_MAP_RULE_TYPE("invalid-map-rule-type", " must be delete, rename, compute, or literal.");

        private final String id;
        private final String explanation;

        FieldRejection(String id, String explanation) {
            this.id = id;
            this.explanation = explanation;
        }
    }

    static final class InvalidField extends IllegalArgumentException {
        private final String path;
        private final FieldRejection rejection;

        private InvalidField(String path, FieldRejection rejection) {
            super(path + rejection.explanation);
            this.path = path;
            this.rejection = rejection;
        }

        String path() {
            return path;
        }

        String reasonId() {
            return rejection.id;
        }

        String safeReason() {
            return path + rejection.explanation;
        }
    }

    private static void validateRelations(List<?> relations, String path, int depth, int[] count) {
        if (depth > PipelineDraftCompiler.MAX_WIZARD_RELATION_DEPTH && !relations.isEmpty()) {
            throw new InvalidField(path, FieldRejection.RELATION_DEPTH_EXCEEDED);
        }
        count[0] += relations.size();
        if (count[0] > PipelineDraftCompiler.MAX_WIZARD_RELATIONS) {
            throw new InvalidField(path, FieldRejection.TOO_MANY_RELATIONS);
        }
        for (int index = 0; index < relations.size(); index++) {
            String itemPath = path + "[" + index + "]";
            Map<String, Object> relation = requireObject(relations.get(index), itemPath);
            requireList(relation, PRIMARY_KEY, itemPath + "." + PRIMARY_KEY);
            if (relation.get(ARRAY_KEY) != null) requireList(relation, ARRAY_KEY, itemPath + "." + ARRAY_KEY);
            if (relation.containsKey(CONDITIONS)) requireList(relation, CONDITIONS, itemPath + "." + CONDITIONS);
            validateTransforms(requireList(relation, TRANSFORMS, itemPath + "." + TRANSFORMS),
                    itemPath + "." + TRANSFORMS);
            validateRelations(requireList(relation, CHILDREN, itemPath + CHILDREN_SUFFIX),
                    itemPath + CHILDREN_SUFFIX, depth + 1, count);
        }
    }
    private static void validateTransforms(List<?> transforms, String path) {
        for (int index = 0; index < transforms.size(); index++) {
            String itemPath = path + "[" + index + "]";
            Map<String, Object> transform = requireObject(transforms.get(index), itemPath);
            if (UNION.equals(transform.get("type"))) {
                Map<String, Object> config = requireObject(transform.get(CONFIG), itemPath + "." + CONFIG);
                requireList(requireObject(config.get(UNION), itemPath + "." + CONFIG + "." + UNION),
                        "from", itemPath + "." + CONFIG + "." + UNION + ".from");
            } else if ("map".equals(transform.get("type"))) {
                Map<String, Object> config = requireObject(transform.get(CONFIG), itemPath + "." + CONFIG);
                Map<String, Object> map = requireObject(config.get("map"), itemPath + "." + CONFIG + ".map");
                requireList(map, FIELDS, itemPath + "." + CONFIG + ".map." + FIELDS);
            }
        }
    }
    private static List<?> requireList(Map<String, Object> value, String field, String path) {
        Object raw = value.get(field);
        if (!(raw instanceof List<?> list)) throw new InvalidField(path, FieldRejection.EXPECTED_ARRAY);
        return list;
    }
    @SuppressWarnings("unchecked") private static Map<String, Object> requireObject(Object raw, String path) {
        if (!(raw instanceof Map<?, ?>)) throw new InvalidField(path, FieldRejection.EXPECTED_OBJECT);
        return (Map<String, Object>) raw;
    }
    static Map<String, Object> view(Map<String, Object> wire) {
        return view(wire, false);
    }

    private static Map<String, Object> view(Map<String, Object> wire, boolean includeFallbacks) {
        Map<String, Object> root = object(wire.get("root"));
        Map<String, Object> config = object(object(wire.get(OUTPUT)).get(CONFIG));
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("root", root.isEmpty() ? null : Map.of("nodeId", rootId(root),
                SOURCE, text(root.get(SOURCE_ID)),
                TABLE, text(root.get(TABLE)), "keys", list(root.get("key")),
                PRIMARY_KEY, String.join(", ", list(root.get("key")).stream().map(Object::toString).toList()),
                "rowCount", "", "columns", List.of(), TRANSFORMS, readTransforms(root.get(PRE_TRANSFORMS))));
        List<Map<String, Object>> rows = list(wire.get("related")).stream().map(AssistantWizardJson::object).toList();
        value.put(RELATIONS, readRelated(rows, rootId(root), text(root.get(TABLE)), 0, includeFallbacks));
        value.put(TRANSFORMS, readTransforms(wire.get(TRANSFORMS)));
        value.put("destinationSourceId", text(config.get(SOURCE_ID)));
        value.put("destinationTable", text(config.get(TABLE)));
        value.put("destinationWriteMode", text(config.getOrDefault("writeMode", "upsert")));
        String onFullLoad = text(config.getOrDefault(ON_FULL_LOAD, config.get(ON_FULL_LOAD_SNAKE)));
        if (!onFullLoad.isBlank()) {
            value.put(DESTINATION_ON_FULL_LOAD, onFullLoad);
        }
        List<Object> matchFields = list(targetOption(config, MATCH_FIELDS, MATCH_FIELDS_SNAKE));
        if (!matchFields.isEmpty()) {
            value.put(DESTINATION_MATCH_FIELDS, matchFields);
        }
        Map<String, Object> matchFieldsByTable = object(
                targetOption(config, MATCH_FIELDS_BY_TABLE, MATCH_FIELDS_BY_TABLE_SNAKE));
        if (!matchFieldsByTable.isEmpty()) {
            value.put(DESTINATION_MATCH_FIELDS_BY_TABLE, matchFieldsByTable);
        }
        Object createMatchIndex = targetOption(config, CREATE_MATCH_INDEX, CREATE_MATCH_INDEX_SNAKE);
        if (Boolean.TRUE.equals(createMatchIndex)) {
            value.put(DESTINATION_CREATE_MATCH_INDEX, true);
        }
        return value;
    }

    private static Object targetOption(Map<String, Object> config, String name, String alias) {
        return config.containsKey(name) ? config.get(name) : config.get(alias);
    }

    static Map<String, Object> workingView(Map<String, Object> wire) {
        Map<String, Object> candidate = view(wire, true);
        candidate.putIfAbsent(DESTINATION_MATCH_FIELDS, List.of());
        candidate.putIfAbsent(DESTINATION_MATCH_FIELDS_BY_TABLE, Map.of());
        candidate.putIfAbsent(DESTINATION_CREATE_MATCH_INDEX, false);
        return candidate;
    }

    static Map<String, Object> candidateView(Map<String, Object> wire) {
        Map<String, Object> candidate = workingView(wire);
        if (wire.containsKey(SOURCE_NODE_CONFIGS)) {
            candidate.put(SOURCE_NODE_CONFIGS, object(wire.get(SOURCE_NODE_CONFIGS)));
        }
        return candidate;
    }

    private static String rootId(Map<String, Object> root) {
        String id = text(root.get("id"));
        return id.isBlank() ? "root" : id;
    }

    private static List<Map<String, Object>> readRelated(List<Map<String, Object>> rows, String parent,
            String table, int depth, boolean includeFallbacks) {
        if (depth > PipelineDraftCompiler.MAX_WIZARD_RELATION_DEPTH
                && rows.stream().anyMatch(row -> parent.equals(row.get("parentId")))) {
            throw new IllegalArgumentException("relation nesting is too deep");
        }
        if (rows.size() > PipelineDraftCompiler.MAX_WIZARD_RELATIONS) throw new IllegalArgumentException("too many relations");
        List<Map<String, Object>> result = new ArrayList<>();
        for (var row : rows) {
            if (!parent.equals(row.get("parentId"))) continue;
            Map<String, Object> relation = object(row.get(RELATION));
            List<Object> on = list(relation.get("on"));
            Map<String, Object> first = on.isEmpty() ? Map.of() : object(on.getFirst());
            Map<String, Object> node = new LinkedHashMap<>();
            node.put("id", row.get("id")); node.put(SOURCE, row.get(SOURCE_ID)); node.put(TABLE, row.get(TABLE));
            String shape = text(relation.get(SHAPE));
            node.put("type", switch (shape) {
                case "flat" -> FLATTEN;
                case ARRAY_SHAPE -> SUB_ARRAY;
                case ROLLUP -> SUB_ROLLUP;
                default -> SUB_DOC;
            });
            node.put(PRIMARY_KEY, list(relation.get("key")));
            List<Object> arrayKey = list(relation.get(ARRAY_KEY));
            if (!arrayKey.isEmpty() || (includeFallbacks && holdsRows(shape))) node.put(ARRAY_KEY, arrayKey);
            node.put("targetField", text(relation.get(PATH)));
            node.put("key", text(first.get(CHILD_FIELD))); node.put(PARENT_KEY, text(first.get(PARENT_FIELD)));
            node.put("parentTable", table); node.put("preProcessing", List.of());
            node.put(CONDITIONS, on.stream().map(AssistantWizardJson::object).map(pair -> Map.of(
                    CHILD_KEY, text(pair.get(CHILD_FIELD)), PARENT_KEY, text(pair.get(PARENT_FIELD)), "parentTable", table, "operator", "=")).toList());
            if (includeFallbacks && relation.containsKey(OR_ON)) {
                node.put("fallbackGroups", fallbackGroups(list(relation.get(OR_ON))));
            }
            if (includeFallbacks && relation.get(TRACK_KEY_CHANGES) instanceof Boolean trackKeyChanges) {
                node.put(TRACK_KEY_CHANGES, trackKeyChanges);
            }
            node.put(TRANSFORMS, readTransforms(row.get(PRE_TRANSFORMS)));
            node.put(CHILDREN, readRelated(rows, text(row.get("id")), text(row.get(TABLE)) + " · " + row.get("id"),
                    depth + 1, includeFallbacks));
            result.add(node);
        }
        return result;
    }

    private static List<Map<String, Object>> fallbackGroups(List<Object> alternatives) {
        List<Map<String, Object>> groups = new ArrayList<>();
        for (Object raw : alternatives) {
            // Stable local IDs keep consecutive validations of the same candidate identical.
            String groupId = "fallback-" + groups.size();
            List<Map<String, String>> rows = new ArrayList<>();
            object(raw).forEach((child, parent) -> rows.add(Map.of("id", groupId + "-" + rows.size(),
                    CHILD_KEY, child, PARENT_KEY, text(parent))));
            groups.add(Map.of("id", groupId, "rows", rows));
        }
        return groups;
    }

    static Map<String, Object> wire(Map<String, Object> view, Map<String, Object> original) {
        Map<String, Object> root = object(view.get("root"));
        var oldRoot = object(original.get("root"));
        String rootId = rootId(oldRoot);
        List<Map<String, Object>> related = new ArrayList<>();
        HashSet<String> clearedArrayKeyIds = new HashSet<>();
        writeRelated(list(view.get(RELATIONS)), rootId, RELATIONS, related, clearedArrayKeyIds, 0);
        retainUnmodeledRelationFields(original, related, clearedArrayKeyIds);
        Map<String, Object> oldOutput = object(original.get(OUTPUT));
        Map<String, Object> output = new LinkedHashMap<>(object(oldOutput.get(CONFIG)));
        output.put(SOURCE_ID, text(view.get("destinationSourceId"))); output.put(TABLE, text(view.get("destinationTable")));
        output.put("inputTable", text(root.get(TABLE))); output.put("writeMode", text(view.get("destinationWriteMode")));
        String onFullLoad = text(view.get(DESTINATION_ON_FULL_LOAD));
        if (!onFullLoad.isBlank()) {
            output.remove(ON_FULL_LOAD_SNAKE);
            output.put(ON_FULL_LOAD, onFullLoad);
        }
        writeDestinationMatchFields(view, output);
        writeDestinationMatchFieldsByTable(view, output);
        writeDestinationCreateMatchIndex(view, output);
        var nextRoot = Map.<String, Object>of("id", rootId, SOURCE_ID, text(root.get(SOURCE)),
                TABLE, text(root.get(TABLE)), "key", list(root.get("keys")),
                PRE_TRANSFORMS, writeTransforms(root.get(TRANSFORMS), ROOT_TRANSFORMS));
        var candidate = new LinkedHashMap<>(Map.<String, Object>of("root", nextRoot, "related", related,
                TRANSFORMS, writeTransforms(view.get(TRANSFORMS), TRANSFORMS),
                OUTPUT, Map.of("kind", oldOutput.getOrDefault("kind", "atlas"), CONFIG, output)));
        if (original.containsKey(SOURCE_NODE_CONFIGS)) {
            candidate.put(SOURCE_NODE_CONFIGS, retainedConfigs(original, nextRoot, related));
        }
        return candidate;
    }

    private static void writeDestinationMatchFields(Map<String, Object> view, Map<String, Object> output) {
        Object raw = view.get(DESTINATION_MATCH_FIELDS);
        if (raw == null) return;
        List<Object> matchFields = list(raw);
        output.remove(MATCH_FIELDS_SNAKE);
        if (matchFields.isEmpty()) {
            output.remove(MATCH_FIELDS);
        } else {
            output.put(MATCH_FIELDS, List.copyOf(matchFields));
        }
    }

    private static void writeDestinationMatchFieldsByTable(Map<String, Object> view, Map<String, Object> output) {
        Object raw = view.get(DESTINATION_MATCH_FIELDS_BY_TABLE);
        if (raw == null) return;
        Map<String, Object> byTable = object(raw);
        output.remove(MATCH_FIELDS_BY_TABLE_SNAKE);
        if (byTable.isEmpty()) {
            output.remove(MATCH_FIELDS_BY_TABLE);
        } else {
            Map<String, Object> copy = new LinkedHashMap<>();
            byTable.forEach((table, fields) -> copy.put(table, List.copyOf(list(fields))));
            output.put(MATCH_FIELDS_BY_TABLE, copy);
        }
    }

    private static void writeDestinationCreateMatchIndex(Map<String, Object> view, Map<String, Object> output) {
        Object raw = view.get(DESTINATION_CREATE_MATCH_INDEX);
        if (raw == null) return;
        output.remove(CREATE_MATCH_INDEX_SNAKE);
        if (Boolean.TRUE.equals(raw)) {
            output.put(CREATE_MATCH_INDEX, true);
        } else {
            output.remove(CREATE_MATCH_INDEX);
        }
    }

    private static void retainUnmodeledRelationFields(Map<String, Object> original,
            List<Map<String, Object>> related, HashSet<String> clearedArrayKeyIds) {
        Map<String, Map<String, Object>> byId = new LinkedHashMap<>();
        for (Object raw : list(original.get("related"))) {
            var row = object(raw);
            byId.put(text(row.get("id")), object(row.get(RELATION)));
        }
        for (var row : related) {
            String id = text(row.get("id"));
            Map<String, Object> previous = byId.get(id);
            if (previous != null) retainRelationFields(previous, object(row.get(RELATION)), clearedArrayKeyIds.contains(id));
        }
    }

    private static void retainRelationFields(Map<String, Object> previous, Map<String, Object> current,
            boolean clearedArrayKey) {
        if (previous.get(OR_ON) != null) current.put(OR_ON, previous.get(OR_ON));
        if (previous.get(TRACK_KEY_CHANGES) != null) current.put(TRACK_KEY_CHANGES, previous.get(TRACK_KEY_CHANGES));
        if (ROLLUP.equals(text(previous.get(SHAPE)))
                && OBJECT_SHAPE.equals(text(current.get(SHAPE)))
                && text(current.get(PATH)).isBlank()) {
            current.put(SHAPE, ROLLUP);
            current.put(PATH, null);
        }
        if (holdsRows(text(previous.get(SHAPE))) && holdsRows(text(current.get(SHAPE)))) {
            if (previous.get(ROLLUP) != null) current.put(ROLLUP, previous.get(ROLLUP));
            if (!clearedArrayKey && list(current.get(ARRAY_KEY)).isEmpty() && !list(previous.get(ARRAY_KEY)).isEmpty()) {
                current.put(ARRAY_KEY, list(previous.get(ARRAY_KEY)));
            }
        }
    }

    private static boolean holdsRows(String shape) {
        return ARRAY_SHAPE.equals(shape) || ROLLUP.equals(shape);
    }
    private static Map<String, Object> retainedConfigs(Map<String, Object> original,
            Map<String, Object> root, List<Map<String, Object>> related) {
        Map<String, Object> previous = object(original.get(SOURCE_NODE_CONFIGS));
        if (previous.isEmpty()) return Map.of();
        var before = inputSources(object(original.get("root")),
                list(original.get("related")).stream().map(AssistantWizardJson::object).toList());
        var retained = new LinkedHashMap<String, Object>();
        inputSources(root, related).forEach((id, source) -> {
            if (source.equals(before.get(id)) && previous.containsKey(id)) retained.put(id, previous.get(id));
        });
        return retained;
    }

    private static Map<String, String> inputSources(Map<String, Object> root, List<Map<String, Object>> related) {
        var sources = new LinkedHashMap<String, String>();
        sources.put(rootId(root), text(root.get(SOURCE_ID)));
        related.forEach(node -> sources.put(text(node.get("id")), text(node.get(SOURCE_ID))));
        return sources;
    }

    private static void writeRelated(List<Object> nodes, String parent, String path, List<Map<String, Object>> rows,
            HashSet<String> clearedArrayKeyIds, int depth) {
        if (depth > PipelineDraftCompiler.MAX_WIZARD_RELATION_DEPTH && !nodes.isEmpty()) {
            throw new InvalidField(path, FieldRejection.RELATION_DEPTH_EXCEEDED);
        }
        for (int index = 0; index < nodes.size(); index++) {
            writeRelatedNode(object(nodes.get(index)), parent, path + "[" + index + "]", rows, clearedArrayKeyIds, depth);
        }
    }
    private static void writeRelatedNode(Map<String, Object> node, String parent, String path,
            List<Map<String, Object>> rows, HashSet<String> clearedArrayKeyIds, int depth) {
        if (rows.size() >= PipelineDraftCompiler.MAX_WIZARD_RELATIONS) {
            throw new InvalidField(path, FieldRejection.TOO_MANY_RELATIONS);
        }
        String type = text(node.get("type"));
        if (!List.of(FLATTEN, SUB_ARRAY, SUB_DOC, SUB_ROLLUP).contains(type)) {
            throw new InvalidField(path + ".type", FieldRejection.INVALID_RELATION_TYPE);
        }
        String id = candidateId(node.get("id"));
        if (holdsRows(relationShape(type)) && node.get(ARRAY_KEY) != null && list(node.get(ARRAY_KEY)).isEmpty()) {
            clearedArrayKeyIds.add(id);
        }
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("parentId", parent);
        row.put(SOURCE_ID, text(node.get(SOURCE)));
        row.put(TABLE, text(node.get(TABLE)));
        row.put(RELATION, relation(node, type));
        row.put(PRE_TRANSFORMS, writeTransforms(node.get(TRANSFORMS), path + "." + TRANSFORMS));
        rows.add(row);
        writeRelated(list(node.get(CHILDREN)), id, path + CHILDREN_SUFFIX, rows, clearedArrayKeyIds, depth + 1);
    }
    private static Map<String, Object> relation(Map<String, Object> node, String type) {
        String shape = relationShape(type);
        Map<String, Object> value = new LinkedHashMap<>();
        value.put(SHAPE, shape);
        value.put(PATH, type.equals(FLATTEN) || type.equals(SUB_ROLLUP) ? null : text(node.get("targetField")));
        value.put("key", list(node.get(PRIMARY_KEY)));
        value.put(ARRAY_KEY, holdsRows(shape) ? list(node.get(ARRAY_KEY)) : List.of());
        value.put("on", relationConditions(node).stream().map(AssistantWizardJson::object)
                .map(condition -> Map.of(CHILD_FIELD, text(condition.get(CHILD_KEY)),
                        PARENT_FIELD, text(condition.get(PARENT_KEY)))).toList());
        return value;
    }
    private static String relationShape(String type) {
        return switch (type) {
            case FLATTEN -> "flat";
            case SUB_ARRAY -> ARRAY_SHAPE;
            case SUB_ROLLUP -> ROLLUP;
            default -> OBJECT_SHAPE;
        };
    }
    private static List<Object> relationConditions(Map<String, Object> node) {
        if (node.containsKey(CONDITIONS)) return list(node.get(CONDITIONS));
        return List.of(Map.of(CHILD_KEY, text(node.get("key")), PARENT_KEY, text(node.get(PARENT_KEY))));
    }
    static List<Map<String, Object>> readTransforms(Object raw) {
        List<Map<String, Object>> result = new ArrayList<>();
        for (Object value : list(raw)) result.add(readTransform(object(value)));
        return result;
    }
    private static Map<String, Object> readTransform(Map<String, Object> step) {
        String type = text(step.get("type"));
        Map<String, Object> fields = object(step.get(FIELDS));
        Map<String, Object> config = "map".equals(type)
                ? withSoftDelete(Map.of(FIELDS, readMapRules(step.get("id"), fields), "passthroughUnlisted", true),
                        step.get(SOFT_DELETE))
                : fields;
        return Map.of("id", text(step.get("id")), "name", type, "type", type, "enabled", true,
                CONFIG, Map.of(type, config));
    }
    private static List<Map<String, Object>> readMapRules(Object id, Map<String, Object> fields) {
        List<Map<String, Object>> rules = new ArrayList<>();
        int index = 0;
        for (var entry : fields.entrySet()) {
            Object value = entry.getValue();
            String text = value instanceof String string ? string : "";
            rules.add(Map.of("id", text(id) + "-" + index++, "outputField", entry.getKey(),
                    "ruleType", readMapRuleType(value, text), "value", readMapRuleValue(value, text)));
        }
        return rules;
    }
    private static String readMapRuleType(Object value, String text) {
        if (Boolean.FALSE.equals(value)) return "delete";
        if (text.startsWith("$")) return "rename";
        if (text.startsWith("=")) return "compute";
        return "literal";
    }
    private static String readMapRuleValue(Object value, String text) {
        return text.startsWith("$") || text.startsWith("=") ? text : JsonWriter.write(value);
    }
    static List<Map<String, Object>> writeTransforms(Object raw) {
        return writeTransforms(raw, TRANSFORMS);
    }
    static List<Map<String, Object>> writeTransforms(Object raw, String path) {
        List<Map<String, Object>> result = new ArrayList<>();
        List<Object> items = list(raw);
        for (int index = 0; index < items.size(); index++) {
            result.add(writeTransform(object(items.get(index)), path + "[" + index + "]"));
        }
        return result;
    }
    private static Map<String, Object> writeTransform(Map<String, Object> step, String path) {
        String type = text(step.get("type"));
        if (!List.of("filter", "map", "unwind", "js", UNION, "aggregate").contains(type)) {
            throw new InvalidField(path + ".type", FieldRejection.UNSUPPORTED_TRANSFORM_TYPE);
        }
        Map<String, Object> config = object(object(step.get(CONFIG)).get(type));
        var wire = Map.<String, Object>of("id", candidateId(step.get("id")), "type", type,
                FIELDS, writeTransformFields(type, config, path));
        return "map".equals(type) ? withSoftDelete(wire, config.get(SOFT_DELETE)) : wire;
    }
    private static Map<String, Object> withSoftDelete(Map<String, Object> value, Object raw) {
        String marker = PipelineDraftJson.mapSoftDeleteColumn(raw);
        if (marker == null) return value;
        var result = new LinkedHashMap<>(value);
        result.put(SOFT_DELETE, marker);
        return result;
    }
    private static String candidateId(Object value) {
        String id = text(value);
        return id.isBlank() ? UUID.randomUUID().toString() : id;
    }
    private static Map<String, Object> writeTransformFields(String type, Map<String, Object> config, String path) {
        return switch (type) {
            case "map" -> writeMapFields(config, path + ".config.map.fields");
            case "filter" -> Map.of("expr", text(config.get("expr")));
            case "js" -> Map.of("script", text(config.get("script")));
            default -> new LinkedHashMap<>(config);
        };
    }
    private static Map<String, Object> writeMapFields(Map<String, Object> config, String path) {
        Map<String, Object> fields = new LinkedHashMap<>();
        List<Object> rawRules = list(config.get(FIELDS));
        for (int index = 0; index < rawRules.size(); index++) {
            Map<String, Object> rule = object(rawRules.get(index));
            fields.put(text(rule.get("outputField")), writeMapValue(rule, path + "[" + index + "].ruleType"));
        }
        return fields;
    }
    private static Object writeMapValue(Map<String, Object> rule, String path) {
        String value = text(rule.get("value"));
        return switch (text(rule.get("ruleType"))) {
            case "delete" -> false;
            case "rename" -> value.startsWith("$") ? value : "$" + value;
            case "compute" -> value.startsWith("=") ? value : "=" + value;
            case "literal" -> parseLiteral(value);
            default -> throw new InvalidField(path, FieldRejection.INVALID_MAP_RULE_TYPE);
        };
    }
    private static Object parseLiteral(String value) {
        try {
            return JsonReader.parse(value);
        } catch (IllegalArgumentException ignored) {
            return value;
        }
    }
    @SuppressWarnings("unchecked") static Map<String, Object> object(Object value) {
        if (value == null) return Map.of();
        if (!(value instanceof Map<?, ?>)) throw new IllegalArgumentException("expected object");
        return (Map<String, Object>) value;
    }
    @SuppressWarnings("unchecked") static List<Object> list(Object value) {
        if (value == null) return List.of();
        if (!(value instanceof List<?>)) throw new IllegalArgumentException("expected list");
        return (List<Object>) value;
    }
    static String text(Object value) { return value instanceof String s ? s : ""; }
}
