package io.tapstate.hostedmcp;

import io.tapstate.control.core.ControlError;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.PipelineDraft;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import tools.jackson.databind.json.JsonMapper;

/** Maps the structured hosted MCP draft tool arguments to and from {@link PipelineDraft}. */
final class HostedMcpDraftJson {

    private static final String SOFT_DELETE = "softDelete";
    private static final Pattern EMPTY_MARKER = Pattern.compile("[\\p{Zs}\\u0009-\\u000D\\u2028\\u2029\\uFEFF]*");
    private static final Set<String> CREATE_KEYS = Set.of(
            "pipelineId", "schemaVersion", "mode", "name", "description", "graph", "wizard", "baseArtifactHash");
    private static final Set<String> REPLACE_KEYS = Set.of(
            "pipelineId", "expectedRevision", "schemaVersion", "mode", "name", "description", "graph", "wizard",
            "baseArtifactHash");

    private HostedMcpDraftJson() {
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
            String id = text(body.get("pipelineId"), "pipelineId");
            if (expectedId != null && !expectedId.equals(id)) {
                throw new IllegalArgumentException("pipelineId does not match target");
            }
            int schemaVersion = schemaVersion(
                    body.getOrDefault("schemaVersion", PipelineDraft.CURRENT_SCHEMA_VERSION));
            String modeText = text(body.get("mode"), "mode").toUpperCase(Locale.ROOT);
            PipelineDraft.Mode mode = PipelineDraft.Mode.valueOf(modeText);
            Map<String, Object> graph = object(body.get("graph"), "graph");
            Map<String, Object> wizard = object(body.get("wizard"), "wizard");
            PipelineDraft.Graph graphModel = graph == null ? null
                    : json.convertValue(normalizeGraphForModel(graph), PipelineDraft.Graph.class);
            PipelineDraft.Wizard wizardModel = wizard == null ? null
                    : json.convertValue(normalizeWizardForModel(wizard), PipelineDraft.Wizard.class);
            Object baseHashValue = body.get("baseArtifactHash");
            if (baseHashValue != null && !(baseHashValue instanceof String)) {
                throw new IllegalArgumentException("baseArtifactHash must be a string or null");
            }
            return new PipelineDraft(
                    id,
                    schemaVersion,
                    revision,
                    mode,
                    textOrNull(body.get("name")),
                    textOrNull(body.get("description")),
                    graphModel,
                    wizardModel,
                    (String) baseHashValue,
                    null,
                    null,
                    Instant.EPOCH,
                    Instant.EPOCH,
                    requireActor(updatedBy));
        } catch (TapstateException failure) {
            throw failure;
        } catch (RuntimeException invalid) {
            throw malformed(invalid.getMessage() == null ? "invalid draft payload" : invalid.getMessage(), invalid);
        }
    }

    static Map<String, Object> write(JsonMapper json, PipelineDraft draft) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("pipelineId", draft.pipelineId());
        result.put("schemaVersion", draft.schemaVersion());
        result.put("revision", draft.revision());
        result.put("mode", draft.mode().name().toLowerCase(Locale.ROOT));
        result.put("name", draft.name());
        result.put("description", draft.description());
        result.put("graph", draft.graph() == null ? null : json.convertValue(draft.graph(), Map.class));
        result.put("wizard", draft.wizard() == null ? null
                : normalizeWizardForWire(json.convertValue(draft.wizard(), Map.class)));
        result.put("baseArtifactHash", draft.baseArtifactHash());
        result.put("publishedDraftRevision", draft.publishedDraftRevision());
        result.put("publishedArtifactHash", draft.publishedArtifactHash());
        result.put("createdAt", draft.createdAt().toString());
        result.put("updatedAt", draft.updatedAt().toString());
        result.put("updatedBy", draft.updatedBy());
        return result;
    }

    private static Map<String, Object> normalizeGraphForModel(Map<String, Object> graph) {
        Map<String, Object> normalized = new LinkedHashMap<>(graph);
        normalized.putIfAbsent("nodes", List.of());
        normalized.putIfAbsent("edges", List.of());
        if (!normalized.containsKey("viewport") || normalized.get("viewport") == null) {
            normalized.put("viewport", Map.of("x", 0.0, "y", 0.0, "zoom", 1.0));
        }
        return normalized;
    }

    private static Map<String, Object> normalizeWizardForModel(Map<String, Object> wizard) {
        Map<String, Object> normalized = new LinkedHashMap<>(wizard);
        normalized.putIfAbsent("related", List.of());
        normalized.putIfAbsent("transforms", List.of());
        normalizeTransformMarkers(normalized, "transforms");
        Map<String, Object> root = object(wizard.get("root"), "root");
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
                    nextRelation.put("shape", value.toUpperCase(Locale.ROOT));
                }
                nextEntry.put("relation", nextRelation);
            }
            return nextEntry;
        }).toList());
        return normalized;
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

    private static Map<String, Object> normalizeWizardForWire(Map<String, Object> wizard) {
        Map<String, Object> normalized = new LinkedHashMap<>(wizard);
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
                    nextRelation.put("shape", value.toLowerCase(Locale.ROOT));
                }
                nextEntry.put("relation", nextRelation);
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
    private static Map<String, Object> object(Object value, String field) {
        if (value == null) {
            return null;
        }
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
