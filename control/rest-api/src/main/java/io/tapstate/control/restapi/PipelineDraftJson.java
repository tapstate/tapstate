package io.tapstate.control.restapi;

import io.tapstate.core.model.ReadMode;
import io.tapstate.spi.store.PipelineDraft;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** Maps the lower-case wire contract to the driver-free PipelineDraft model. */
final class PipelineDraftJson {

    private static final String SOFT_DELETE = "softDelete";
    private static final String READ_MODE = "readMode";
    private static final String START_FROM = "startFrom";
    private static final String SOURCE_START_FROM = "sourceStartFrom";
    // The Web form treats ECMAScript trim whitespace as empty and keeps nonblank names verbatim.
    private static final Pattern EMPTY_MARKER = Pattern.compile("[\\p{Zs}\\u0009-\\u000D\\u2028\\u2029\\uFEFF]*");

    private PipelineDraftJson() {
    }

    static PipelineDraft read(ObjectMapper json, Map<?, ?> body, String pathId, long defaultRevision,
            String updatedBy) {
        String id = text(body.get("pipelineId"), "pipelineId");
        if (pathId != null && !pathId.equals(id)) {
            throw new IllegalArgumentException("pipelineId does not match the path");
        }
        int schemaVersion = schemaVersion(
                body.containsKey("schemaVersion") ? body.get("schemaVersion") : PipelineDraft.CURRENT_SCHEMA_VERSION);
        long revision = defaultRevision;
        String mode = text(body.get("mode"), "mode").toUpperCase(java.util.Locale.ROOT);
        Map<String, Object> graph = object(body.get("graph"));
        Map<String, Object> wizard = object(body.get("wizard"));
        PipelineDraft.Graph graphModel = graph == null ? null
                : json.convertValue(graph, PipelineDraft.Graph.class);
        PipelineDraft.Wizard wizardModel = wizard == null ? null
                : json.convertValue(normalizeWizardForModel(wizard), PipelineDraft.Wizard.class);
        Object baseHashValue = body.get("baseArtifactHash");
        if (baseHashValue != null && !(baseHashValue instanceof String)) {
            throw new IllegalArgumentException("baseArtifactHash must be a string or null");
        }
        PipelineDraft.Settings settingsModel = readSettings(body.get("settings"));
        if (settingsModel == null && wizardModel != null && wizardModel.readMode() != null) {
            settingsModel = new PipelineDraft.Settings(wizardModel.readMode(), null, Map.of());
        }
        return new PipelineDraft(
                id,
                schemaVersion,
                revision,
                PipelineDraft.Mode.valueOf(mode),
                textOrNull(body.get("name")),
                textOrNull(body.get("description")),
                graphModel,
                wizardModel,
                (String) baseHashValue,
                null,
                null,
                java.time.Instant.EPOCH,
                java.time.Instant.EPOCH,
                requireActor(updatedBy),
                settingsModel);
    }

    static Map<String, Object> write(ObjectMapper json, PipelineDraft draft) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("pipelineId", draft.pipelineId());
        result.put("schemaVersion", draft.schemaVersion());
        result.put("revision", draft.revision());
        result.put("mode", draft.mode().name().toLowerCase(java.util.Locale.ROOT));
        result.put("name", draft.name());
        result.put("description", draft.description());
        result.put("graph", draft.graph() == null ? null : json.convertValue(draft.graph(), Map.class));
        result.put("wizard", draft.wizard() == null ? null
                : normalizeWizardForWire(json.convertValue(draft.wizard(), Map.class), draft.wizard().readMode()));
        PipelineDraft.Settings effective = draft.effectiveSettings();
        if (effective != null) {
            result.put("settings", writeSettings(effective));
        }
        result.put("baseArtifactHash", draft.baseArtifactHash());
        result.put("publishedDraftRevision", draft.publishedDraftRevision());
        result.put("publishedArtifactHash", draft.publishedArtifactHash());
        result.put("createdAt", draft.createdAt());
        result.put("updatedAt", draft.updatedAt());
        result.put("updatedBy", draft.updatedBy());
        return result;
    }

    private static PipelineDraft.Settings readSettings(Object raw) {
        if (raw == null) {
            return null;
        }
        Map<String, Object> map = object(raw);
        if (map == null) {
            throw new IllegalArgumentException("settings must be an object");
        }
        for (String key : map.keySet()) {
            if (!READ_MODE.equals(key) && !START_FROM.equals(key) && !SOURCE_START_FROM.equals(key)) {
                throw new IllegalArgumentException("unsupported settings field: " + key);
            }
        }
        ReadMode readMode = parseReadMode(map.get(READ_MODE), "settings.readMode");
        String startFrom = textOrNull(map.get(START_FROM));
        Map<String, String> sourceStartFrom = new LinkedHashMap<>();
        Object rawSources = map.get(SOURCE_START_FROM);
        if (rawSources != null) {
            if (!(rawSources instanceof Map<?, ?> sources)) {
                throw new IllegalArgumentException("settings.sourceStartFrom must be an object");
            }
            sources.forEach((key, value) -> {
                if (!(key instanceof String binding) || binding.isBlank()) {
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

    private static Map<String, Object> writeSettings(PipelineDraft.Settings settings) {
        Map<String, Object> result = new LinkedHashMap<>();
        if (settings.readMode() != null) {
            result.put(READ_MODE, settings.readMode().yaml());
        }
        if (settings.startFrom() != null) {
            result.put(START_FROM, settings.startFrom());
        }
        if (!settings.sourceStartFrom().isEmpty()) {
            result.put(SOURCE_START_FROM, new LinkedHashMap<>(settings.sourceStartFrom()));
        }
        return result;
    }

    private static ReadMode parseReadMode(Object raw, String field) {
        if (raw == null) {
            return null;
        }
        if (!(raw instanceof String value)) {
            throw new IllegalArgumentException(field + " must be a string");
        }
        for (ReadMode mode : ReadMode.values()) {
            if (mode.yaml().equals(value)) {
                return mode;
            }
        }
        throw new IllegalArgumentException("unsupported " + field + ": " + value);
    }

    private static Map<String, Object> normalizeWizardForModel(Map<String, Object> wizard) {
        Map<String, Object> normalized = new LinkedHashMap<>(wizard);
        Object readMode = normalized.get("readMode");
        if (readMode != null) {
            normalized.put("readMode", parseReadMode(readMode, "wizard.readMode").name());
        }
        normalizeTransformMarkers(normalized, "transforms");
        Map<String, Object> root = object(wizard.get("root"));
        if (root != null) {
            var nextRoot = new LinkedHashMap<>(root);
            normalizeTransformMarkers(nextRoot, "preTransforms");
            normalized.put("root", nextRoot);
        }
        Object relatedValue = normalized.get("related");
        if (!(relatedValue instanceof List<?> related)) {
            return normalized;
        }

        normalized.put("related", related.stream().map(item -> {
            if (!(item instanceof Map<?, ?> relationEntry)) {
                return item;
            }
            Map<String, Object> nextEntry = new LinkedHashMap<>();
            relationEntry.forEach((key, value) -> nextEntry.put(String.valueOf(key), value));
            normalizeTransformMarkers(nextEntry, "preTransforms");
            Object relationValue = nextEntry.get("relation");
            if (relationValue instanceof Map<?, ?> relation) {
                Map<String, Object> nextRelation = new LinkedHashMap<>();
                relation.forEach((key, value) -> nextRelation.put(String.valueOf(key), value));
                Object shape = nextRelation.get("shape");
                if (shape instanceof String value) {
                    nextRelation.put("shape", value.toUpperCase(java.util.Locale.ROOT));
                }
                requireAlternativeMappings(nextRelation.get("orOn"));
                nextEntry.put("relation", nextRelation);
            }
            return nextEntry;
        }).toList());
        return normalized;
    }

    private static void requireAlternativeMappings(Object value) {
        if (value == null) return;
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
            owner.put(key, transforms.stream().map(PipelineDraftJson::normalizeTransformMarker).toList());
        }
    }

    private static Object normalizeTransformMarker(Object value) {
        Map<String, Object> transform = object(value);
        if (transform == null || transform.get(SOFT_DELETE) == null) return value;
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

    static String mapSoftDeleteColumn(Object raw) {
        if (raw == null) return null;
        if (!(raw instanceof String marker)) throw new IllegalArgumentException("softDelete must be a string");
        return marker.isBlank() || EMPTY_MARKER.matcher(marker).matches() ? null : marker;
    }

    /** Maps authored Wizard enums to their wire spelling. */
    private static Map<String, Object> normalizeWizardForWire(Map<String, Object> wizard, ReadMode readMode) {
        Map<String, Object> normalized = new LinkedHashMap<>(wizard);
        if (readMode == null) normalized.remove("readMode");
        else normalized.put("readMode", readMode.yaml());
        Object relatedValue = normalized.get("related");
        if (!(relatedValue instanceof List<?> related)) {
            return normalized;
        }

        normalized.put("related", related.stream().map(item -> {
            if (!(item instanceof Map<?, ?> relationEntry)) {
                return item;
            }
            Map<String, Object> nextEntry = new LinkedHashMap<>();
            relationEntry.forEach((key, value) -> nextEntry.put(String.valueOf(key), value));
            Object relationValue = nextEntry.get("relation");
            if (relationValue instanceof Map<?, ?> relation) {
                Map<String, Object> nextRelation = new LinkedHashMap<>();
                relation.forEach((key, value) -> nextRelation.put(String.valueOf(key), value));
                Object shape = nextRelation.get("shape");
                if (shape instanceof String value) {
                    nextRelation.put("shape", value.toLowerCase(java.util.Locale.ROOT));
                }
                if (nextRelation.get("orOn") == null) {
                    nextRelation.remove("orOn");
                }
                nextEntry.put("relation", nextRelation);
            }
            return nextEntry;
        }).toList());
        return normalized;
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
    private static Map<String, Object> object(Object value) {
        return value instanceof Map<?, ?> map ? (Map<String, Object>) map : null;
    }
}
