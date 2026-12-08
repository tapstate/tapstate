package io.tapstate.hostedmcp;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Immutable deployment catalog of snapshot Source profiles available to hosted MCP writes. */
public final class HostedMcpSourceProfiles {

    private static final HostedMcpSourceProfiles EMPTY = new HostedMcpSourceProfiles(Map.of());

    private final Map<String, HostedMcpSourceProfile> byId;

    private HostedMcpSourceProfiles(Map<String, HostedMcpSourceProfile> byId) {
        this.byId = Collections.unmodifiableMap(byId);
    }

    public static HostedMcpSourceProfiles empty() {
        return EMPTY;
    }

    public static HostedMcpSourceProfiles of(Collection<HostedMcpSourceProfile> profiles) {
        Objects.requireNonNull(profiles, "profiles");
        if (profiles.isEmpty()) {
            return EMPTY;
        }
        List<HostedMcpSourceProfile> validated = new ArrayList<>(profiles.size());
        for (HostedMcpSourceProfile profile : profiles) {
            validated.add(Objects.requireNonNull(profile, "profile"));
        }
        validated.sort(Comparator.comparing(HostedMcpSourceProfile::id));
        Map<String, HostedMcpSourceProfile> map = new LinkedHashMap<>();
        for (HostedMcpSourceProfile profile : validated) {
            if (map.putIfAbsent(profile.id(), profile) != null) {
                throw new IllegalArgumentException("Duplicate hosted MCP source profile id: " + profile.id());
            }
        }
        return new HostedMcpSourceProfiles(map);
    }

    public Optional<HostedMcpSourceProfile> find(String profileId) {
        if (profileId == null || profileId.isBlank()) {
            return Optional.empty();
        }
        return Optional.ofNullable(byId.get(profileId));
    }

    /** Returns credential-free metadata for listing configured snapshot profiles. */
    public List<Map<String, Object>> summaries() {
        return byId.values().stream().map(profile -> {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("profileId", profile.id());
            item.put("connector", profile.connector());
            item.put("mode", "snapshot");
            if (profile.description() != null) {
                item.put("description", profile.description());
            }
            return Collections.unmodifiableMap(item);
        }).toList();
    }

    public boolean isEmpty() {
        return byId.isEmpty();
    }

    @Override
    public String toString() {
        return "HostedMcpSourceProfiles[ids=" + byId.keySet() + "]";
    }
}
