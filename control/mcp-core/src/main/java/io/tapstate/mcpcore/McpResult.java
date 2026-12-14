package io.tapstate.mcpcore;

import io.tapstate.control.client.ControlResponse;
import io.tapstate.control.core.ControlError;
import io.tapstate.core.common.DiagnosticCodeSource;
import io.tapstate.core.common.McpErrorDefinitions;
import io.tapstate.core.common.ProductErrorDefinition;
import io.tapstate.core.common.Severity;
import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.messages.MessageCatalog;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Structured tool result, including MCP's protocol-level error bit. */
public record McpResult(boolean error, Map<String, Object> body) {

    private static final MessageCatalog MESSAGES = MessageCatalog.bundled();

    public McpResult {
        body = Collections.unmodifiableMap(new LinkedHashMap<>(body));
    }

    public static McpResult from(ControlResponse response) {
        return switch (response) {
            case ControlResponse.Success success -> success(success.body());
            case ControlResponse.Rejected rejected -> rejected(rejected);
            case ControlResponse.Unreachable ignored -> coded(ControlError.UNREACHABLE, Map.of());
        };
    }

    public static McpResult success(Object value) {
        if (value instanceof Map<?, ?> map) {
            return new McpResult(false, stringKeys(map));
        }
        return new McpResult(false, value == null ? Map.of() : Map.of("value", value));
    }

    /** Enriches successful artifact advisories without changing acceptance or server-authored text. */
    public McpResult withWarningText() {
        if (error || !(body.get("warnings") instanceof List<?> warnings)) {
            return this;
        }
        Map<String, Object> enriched = new LinkedHashMap<>(body);
        enriched.put("warnings", warnings.stream().map(McpResult::warningText).toList());
        return new McpResult(false, enriched);
    }

    private static Object warningText(Object warning) {
        if (!(warning instanceof Map<?, ?> raw) || raw.containsKey("message")
                || (raw.containsKey("solution") && !(raw.get("solution") instanceof String))
                || (raw.containsKey(DiagnosticCodeSource.FIELD)
                    && !DiagnosticCodeSource.TAPSTATE_STANDARD.equals(raw.get(DiagnosticCodeSource.FIELD))
                    && !DiagnosticCodeSource.TAPSTATE_LEGACY.equals(raw.get(DiagnosticCodeSource.FIELD)))
                || !(raw.get("code") instanceof String code)
                || !(raw.get("params") instanceof Map<?, ?> params)
                || !params.keySet().stream().allMatch(String.class::isInstance)) {
            return warning;
        }
        Map<String, Object> arguments = stringKeys(params);
        var complete = MESSAGES.renderComplete(code, arguments);
        if (complete.isEmpty()) {
            return warning;
        }
        var rendered = complete.orElseThrow();
        Map<String, Object> enriched = stringKeys(raw);
        enriched.put("message", rendered.message());
        if (rendered.solution() != null) {
            enriched.putIfAbsent("solution", rendered.solution());
        }
        return enriched;
    }

    public static McpResult coded(ProductErrorDefinition definition, Map<String, Object> params) {
        return coded(new DefinitionErrorCode(definition), params);
    }

    public static McpResult coded(TapstateErrorCode code, Map<String, Object> params) {
        MessageCatalog.Rendered rendered = MESSAGES.render(code, params);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("code", code.code());
        body.put("message", rendered.message());
        body.put("params", params);
        if (rendered.solution() != null) {
            body.put("solution", rendered.solution());
        }
        return new McpResult(true, body);
    }

    private static McpResult rejected(ControlResponse.Rejected rejected) {
        if (rejected.code().isBlank()) {
            return coded(McpErrorDefinitions.SERVER_REJECTED, Map.of("status", rejected.status()));
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("code", rejected.code());
        body.put("message", rejected.message());
        body.put("params", rejected.params());
        body.put("status", rejected.status());
        rejected.detail().forEach(body::putIfAbsent);
        return new McpResult(true, body);
    }

    private static Map<String, Object> stringKeys(Map<?, ?> source) {
        Map<String, Object> result = new LinkedHashMap<>();
        source.forEach((key, value) -> result.put(String.valueOf(key), value));
        return result;
    }

    private record DefinitionErrorCode(ProductErrorDefinition definition) implements TapstateErrorCode {
        @Override
        public String code() {
            return definition.code();
        }

        @Override
        public Severity severity() {
            return definition.severity();
        }

        @Override
        public Set<String> placeholders() {
            return definition.parameters();
        }
    }
}
