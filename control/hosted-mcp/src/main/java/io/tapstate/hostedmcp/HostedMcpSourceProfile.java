package io.tapstate.hostedmcp;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

/** Operator-configured, Cluster-local snapshot Source connection profile. */
public record HostedMcpSourceProfile(
        String id,
        String connector,
        Map<String, Object> config,
        String description) {

    private static final Pattern PROFILE_ID = Pattern.compile("[a-z0-9][a-z0-9._-]{0,63}");

    public HostedMcpSourceProfile {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(connector, "connector");
        Objects.requireNonNull(config, "config");
        if (!PROFILE_ID.matcher(id).matches()) {
            throw new IllegalArgumentException("Hosted MCP source profile id must be lower-case alphanumeric");
        }
        if (connector.isBlank()) {
            throw new IllegalArgumentException("Hosted MCP source profile connector must be non-blank");
        }
        config = copyMap(config);
        if (config.isEmpty()) {
            throw new IllegalArgumentException("Hosted MCP source profile config must not be empty");
        }
        if (description != null && description.isBlank()) {
            description = null;
        }
    }

    private static Map<String, Object> copyMap(Map<String, Object> source) {
        Map<String, Object> copy = new LinkedHashMap<>();
        source.forEach((key, value) -> {
            if (key == null || key.isBlank()) {
                throw new IllegalArgumentException("Hosted MCP source profile config keys must be non-blank");
            }
            copy.put(key, copyValue(value));
        });
        return Collections.unmodifiableMap(copy);
    }

    @SuppressWarnings("unchecked")
    private static Object copyValue(Object value) {
        if (value instanceof Map<?, ?> nested) {
            Map<String, Object> copy = new LinkedHashMap<>();
            nested.forEach((k, v) -> copy.put(String.valueOf(k), copyValue(v)));
            return Collections.unmodifiableMap(copy);
        }
        if (value instanceof List<?> list) {
            return list.stream().map(HostedMcpSourceProfile::copyValue).toList();
        }
        return value;
    }

    @Override
    public String toString() {
        return "HostedMcpSourceProfile[id=" + id
                + ", connector=" + connector
                + ", configKeys=" + config.keySet()
                + "]";
    }
}
