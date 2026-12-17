package io.tapstate.hostedmcp;

import io.tapstate.control.core.ControlError;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.ReadMode;
import io.tapstate.spi.store.PipelineDraft;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/** Maps the structured hosted MCP draft tool arguments to and from {@link PipelineDraft}. */
final class HostedMcpDraftJson {

    private static final String SOFT_DELETE = "softDelete";
    private static final String PIPELINE_ID = "pipelineId";
    private static final String SCHEMA_VERSION = "schemaVersion";
    private static final String MODE = "mode";
    private static final String NAME = "name";
    private static final String DESCRIPTION = "description";
    private static final String GRAPH = "graph";
    private static final String WIZARD = "wizard";
    private static final String SETTINGS = "settings";
    private static final String READ_MODE = "readMode";
    private static final String START_FROM = "startFrom";
    private static final String SOURCE_START_FROM = "sourceStartFrom";
    private static final String BASE_ARTIFACT_HASH = "baseArtifactHash";
    private static final String VIEWPORT = "viewport";
    private static final String RELATED = "related";
    private static final String RELATION = "relation";
    private static final String SHAPE = "shape";
    private static final String OR_ON = "orOn";
    private static final Pattern EMPTY_MARKER = Pattern.compile("[\\p{Zs}\\u0009-\\u000D\\u2028\\u2029\\uFEFF]*");
    private static final Set<String> CREATE_KEYS = Set.of(
            PIPELINE_ID, SCHEMA_VERSION, MODE, NAME, DESCRIPTION, GRAPH, WIZARD, SETTINGS, BASE_ARTIFACT_HASH);
    private static final Set<String> REPLACE_KEYS = Set.of(
            PIPELINE_ID, "expectedRevision", SCHEMA_VERSION, MODE, NAME, DESCRIPTION, GRAPH, WIZARD, SETTINGS,
            BASE_ARTIFACT_HASH);

    private HostedMcpDraftJson() {
    }

    static JsonMapper strictMapper() {
        return JsonMapper.builder()
                .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .build();
    }

    static PipelineDraft readForCreate(JsonMapper json, Map<String, Object> arguments, String updatedBy) {
        rejectUnknownKeys(arguments, CREATE_KEYS);
        return read(json, arguments, null, 1, updatedBy);
    }

    static PipelineDraft readForReplace(JsonMapper json, Map<String, Object> arguments, String pipelineId,
            long nextRevision, String updatedBy) {
        rejectUnknownKeys(arguments, REPLACE_KEYS);
        return read(json, arguments, pipelineId, nextRevision, updatedBy);
    }

    private static PipelineDraft read(JsonMapper json, Map<String, Object> body, String expectedId,
            long revision, String updatedBy) {
        try {
            String id = text(body.get(PIPELINE_ID), PIPELINE_ID);
            if (expectedId != null && !expectedId.equals(id)) {
                throw new IllegalArgumentException("pipelineId does not match target");
            }
            int schemaVersion = schemaVersion(
                    body.getOrDefault(SCHEMA_VERSION, PipelineDraft.CURRENT_SCHEMA_VERSION));
            String modeText = text(body.get(MODE), MODE).toUpperCase(Locale.ROOT);
            PipelineDraft.Mode mode = PipelineDraft.Mode.valueOf(modeText);
            PipelineDraft.Graph graphModel = body.get(GRAPH) == null ? null
                    : json.convertValue(normalizeGraphForModel(requireObject(body.get(GRAPH), GRAPH)),
                            PipelineDraft.Graph.class);
            PipelineDraft.Wizard wizardModel = body.get(WIZARD) == null ? null
                    : json.convertValue(normalizeWizardForModel(requireObject(body.get(WIZARD), WIZARD)),
                            PipelineDraft.Wizard.class);
            Object baseHashValue = body.get(BASE_ARTIFACT_HASH);
            if (baseHashValue != null && !(baseHashValue instanceof String)) {
                throw new IllegalArgumentException("baseArtifactHash must be a string or null");
            }
            PipelineDraft.Settings settingsModel = readSettings(body.get(SETTINGS));
            if (settingsModel == null && wizardModel != null && wizardModel.readMode() != null) {
                settingsModel = new PipelineDraft.Settings(wizardModel.readMode(), null, Map.of());
            }
            return new PipelineDraft(
                    id,
                    schemaVersion,
                    revision,
                    mode,
                    textOrNull(body.get(NAME)),
                    textOrNull(body.get(DESCRIPTION)),
                    graphModel,
                    wizardModel,
                    (String) baseHashValue,
                    null,
                    null,
                    Instant.EPOCH,
                    Instant.EPOCH,
                    requireActor(updatedBy),
                    settingsModel);
        } catch (TapstateException failure) {
            throw failure;
        } catch (RuntimeException invalid) {
            throw malformed(invalid.getMessage() == null ? "invalid draft payload" : invalid.getMessage(), invalid);
        }
    }

    static Map<String, Object> write(JsonMapper json, PipelineDraft draft) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put(PIPELINE_ID, draft.pipelineId());
        result.put(SCHEMA_VERSION, draft.schemaVersion());
        result.put("revision", draft.revision());
        result.put(MODE, draft.mode().name().toLowerCase(Locale.ROOT));
        result.put(NAME, draft.name());
        result.put(DESCRIPTION, draft.description());
        result.put(GRAPH, draft.graph() == null ? null : json.convertValue(draft.graph(), Map.class));
        result.put(WIZARD, draft.wizard() == null ? null
                : normalizeWizardForWire(json.convertValue(draft.wizard(), Map.class), draft.wizard().readMode()));
        PipelineDraft.Settings effective = draft.effectiveSettings();
        if (effective != null) {
            result.put(SETTINGS, writeSettings(effective));
        }
        result.put(BASE_ARTIFACT_HASH, draft.baseArtifactHash());
        result.put("publishedDraftRevision", draft.publishedDraftRevision());
        result.put("publishedArtifactHash", draft.publishedArtifactHash());
        result.put("createdAt", draft.createdAt().toString());
        result.put("updatedAt", draft.updatedAt().toString());
        result.put("updatedBy", draft.updatedBy());
        return result;
    }

    private static PipelineDraft.Settings readSettings(Object raw) {
        if (raw == null) return null;
        Map<String, Object> map = requireObject(raw, SETTINGS);
        rejectUnknownKeys(map, Set.of(READ_MODE, START_FROM, SOURCE_START_FROM));
        ReadMode readMode = parseReadMode(map.get(READ_MODE), "settings.readMode");
        String startFrom = textOrNull(map.get(START_FROM));
        Map<String, String> sourceStartFrom = new LinkedHashMap<>();
        Object rawSources = map.get(SOURCE_START_FROM);
        if (rawSources != null) {
            Map<String, Object> sources = requireObject(rawSources, "settings.sourceStartFrom");
            sources.forEach((binding, value) -> {
                if (binding == null || binding.isBlank()) {
                    throw new IllegalArgumentException("settings.sourceStartFrom keys must be non-blank strings");
                }
                if (value != null && !(value instanceof String)) {
                    throw new IllegalArgumentException("settings.sourceStartFrom values must be strings");
                }
                if (value instanceof String text && !text.isBlank()) {
                    sourceStartFrom.put(binding, text);
                }
            });
        }
        return PipelineDraft.Settings.normalize(new PipelineDraft.Settings(readMode, startFrom, sourceStartFrom));
    }

    private static ReadMode parseReadMode(Object raw, String field) {
        if (raw == null) return null;
        if (!(raw instanceof String value)) {
            throw new IllegalArgumentException(field + " must be a string");
        }
        for (ReadMode candidate : ReadMode.values()) {
            if (candidate.yaml().equals(value)) {
                return candidate;
            }
        }
        throw new IllegalArgumentException("unsupported " + field + ": " + value);
    }

    private static Map<String, Object> writeSettings(PipelineDraft.Settings settings) {
        Map<String, Object> result = new LinkedHashMap<>();
        if (settings.readMode() != null) result.put(READ_MODE, settings.readMode().yaml());
        if (settings.startFrom() != null) result.put(START_FROM, settings.startFrom());
        if (!settings.sourceStartFrom().isEmpty()) {
            result.put(SOURCE_START_FROM, new LinkedHashMap<>(settings.sourceStartFrom()));
        }
        return result;
    }

    private static Map<String, Object> normalizeGraphForModel(Map<String, Object> graph) {
        Map<String, Object> normalized = new LinkedHashMap<>(graph);
        normalized.putIfAbsent("nodes", List.of());
        normalized.putIfAbsent("edges", List.of());
        if (!normalized.containsKey(VIEWPORT) || normalized.get(VIEWPORT) == null) {
            normalized.put(VIEWPORT, Map.of("x", 0.0, "y", 0.0, "zoom", 1.0));
        }
        return normalized;
    }

    private static Map<String, Object> normalizeWizardForModel(Map<String, Object> wizard) {
        Map<String, Object> normalized = new LinkedHashMap<>(wizard);
        Object readMode = normalized.get(READ_MODE);
        if (readMode != null) {
            normalized.put(READ_MODE, parseReadMode(readMode, "wizard.readMode").name());
        }
        normalized.putIfAbsent(RELATED, List.of());
        normalized.putIfAbsent("transforms", List.of());
        normalizeTransformMarkers(normalized, "transforms");
        if (wizard.get("root") != null) {
            var nextRoot = new LinkedHashMap<>(requireObject(wizard.get("root"), "root"));
            normalizeTransformMarkers(nextRoot, "preTransforms");
            normalized.put("root", nextRoot);
        }
        Object relatedValue = normalized.get(RELATED);
        if (!(relatedValue instanceof List<?> related)) {
            return normalized;
        }
        normalized.put(RELATED, related.stream().map(item -> {
            if (!(item instanceof Map<?, ?> relationEntry)) {
                return item;
            }
            Map<String, Object> nextEntry = new LinkedHashMap<>();
            relationEntry.forEach((key, value) -> nextEntry.put(String.valueOf(key), value));
            normalizeTransformMarkers(nextEntry, "preTransforms");
            Object relationValue = nextEntry.get(RELATION);
            if (relationValue instanceof Map<?, ?> relation) {
                Map<String, Object> nextRelation = new LinkedHashMap<>();
                relation.forEach((key, value) -> nextRelation.put(String.valueOf(key), value));
                Object shape = nextRelation.get(SHAPE);
                if (shape instanceof String value) {
                    nextRelation.put(SHAPE, value.toUpperCase(Locale.ROOT));
                }
                requireAlternativeMappings(nextRelation.get(OR_ON));
                nextEntry.put(RELATION, nextRelation);
            }
            return nextEntry;
        }).toList());
        return normalized;
    }

    private static void requireAlternativeMappings(Object value) {
        if (value == null) {
            return;
        }
        if (!(value instanceof List<?> alternatives)) {
            throw new IllegalArgumentException("relation orOn must be a list of field mappings");
        }
        for (Object alternative : alternatives) {
            if (!(alternative instanceof Map<?, ?> mapping) || mapping.values().stream()
                    .anyMatch(field -> !(field instanceof String))) {
                throw new IllegalArgumentException("relation orOn mappings must name parent fields as strings");
            }
        }
    }

    private static void normalizeTransformMarkers(Map<String, Object> owner, String key) {
        if (owner.get(key) instanceof List<?> transforms) {
            owner.put(key, transforms.stream().map(HostedMcpDraftJson::normalizeTransformMarker).toList());
        }
    }

    private static Object normalizeTransformMarker(Object value) {
        Map<String, Object> transform = objectOrNull(value);
        if (transform == null || transform.get(SOFT_DELETE) == null) {
            return value;
        }
        if (!"map".equals(transform.get("type"))) {
            throw new IllegalArgumentException("softDelete is only supported on Map transforms");
        }
        String marker = mapSoftDeleteColumn(transform.get(SOFT_DELETE));
        if (marker == null) {
            var cleared = new LinkedHashMap<>(transform);
            cleared.remove(SOFT_DELETE);
            return cleared;
        }
        if (transform.get("fields") instanceof Map<?, ?> fields && fields.containsKey(marker)) {
            throw new IllegalArgumentException("softDelete names a column also declared under fields");
        }
        return value;
    }

    private static String mapSoftDeleteColumn(Object raw) {
        if (raw == null) {
            return null;
        }
        if (!(raw instanceof String marker)) {
            throw new IllegalArgumentException("softDelete must be a string");
        }
        return marker.isBlank() || EMPTY_MARKER.matcher(marker).matches() ? null : marker;
    }

    private static Map<String, Object> normalizeWizardForWire(Map<String, Object> wizard, ReadMode readMode) {
        Map<String, Object> normalized = new LinkedHashMap<>(wizard);
        if (readMode == null) {
            normalized.remove(READ_MODE);
        } else {
            normalized.put(READ_MODE, readMode.yaml());
        }
        Object relatedValue = normalized.get(RELATED);
        if (!(relatedValue instanceof List<?> related)) {
            return normalized;
        }
        normalized.put(RELATED, related.stream().map(item -> {
            if (!(item instanceof Map<?, ?> relationEntry)) {
                return item;
            }
            Map<String, Object> nextEntry = new LinkedHashMap<>();
            relationEntry.forEach((key, value) -> nextEntry.put(String.valueOf(key), value));
            Object relationValue = nextEntry.get(RELATION);
            if (relationValue instanceof Map<?, ?> relation) {
                Map<String, Object> nextRelation = new LinkedHashMap<>();
                relation.forEach((key, value) -> nextRelation.put(String.valueOf(key), value));
                Object shape = nextRelation.get(SHAPE);
                if (shape instanceof String value) {
                    nextRelation.put(SHAPE, value.toLowerCase(Locale.ROOT));
                }
                if (nextRelation.get(OR_ON) == null) {
                    nextRelation.remove(OR_ON);
                }
                nextEntry.put(RELATION, nextRelation);
            }
            return nextEntry;
        }).toList());
        return normalized;
    }

    private static void rejectUnknownKeys(Map<String, Object> arguments, Set<String> allowed) {
        for (String key : arguments.keySet()) {
            if (!allowed.contains(key)) {
                throw malformed("unsupported argument: " + key, null);
            }
        }
    }

    private static String text(Object value, String field) {
        if (!(value instanceof String string) || string.isBlank()) {
            throw new IllegalArgumentException(field + " must be non-blank");
        }
        return string;
    }

    private static String requireActor(String updatedBy) {
        if (updatedBy == null || updatedBy.isBlank()) {
            throw new IllegalArgumentException("updatedBy must be supplied by the authenticated caller");
        }
        return updatedBy;
    }

    private static String textOrNull(Object value) {
        if (value == null) {
            return null;
        }
        if (!(value instanceof String string)) {
            throw new IllegalArgumentException("text field must be a string");
        }
        return string;
    }

    private static int schemaVersion(Object value) {
        if (!(value instanceof Number number)) {
            throw new IllegalArgumentException("schemaVersion must be an integer");
        }
        try {
            return new BigDecimal(number.toString()).intValueExact();
        } catch (NumberFormatException | ArithmeticException error) {
            throw new IllegalArgumentException("schemaVersion must be an integer in range", error);
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> requireObject(Object value, String field) {
        if (value instanceof Map<?, ?> map) {
            return (Map<String, Object>) map;
        }
        throw new IllegalArgumentException(field + " must be an object");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> objectOrNull(Object value) {
        return value instanceof Map<?, ?> map ? (Map<String, Object>) map : null;
    }

    private static TapstateException malformed(String reason, Throwable cause) {
        return new TapstateException(ControlError.MALFORMED_REQUEST, Map.of("reason", reason), cause);
    }
}
