package io.tapstate.app;

import io.tapstate.hostedmcp.HostedMcpSourceProfile;
import io.tapstate.hostedmcp.HostedMcpSourceProfiles;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Deployment-managed settings for the opt-in hosted MCP endpoint. */
@ConfigurationProperties("tapstate.cloud.mcp")
public final class HostedMcpProperties {

    private boolean enabled;
    private Map<String, SourceProfile> sourceProfiles = new LinkedHashMap<>();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public Map<String, SourceProfile> getSourceProfiles() {
        return sourceProfiles;
    }

    public void setSourceProfiles(Map<String, SourceProfile> sourceProfiles) {
        this.sourceProfiles = sourceProfiles == null ? new LinkedHashMap<>() : new LinkedHashMap<>(sourceProfiles);
    }

    HostedMcpSourceProfiles toSourceProfiles() {
        if (sourceProfiles.isEmpty()) {
            return HostedMcpSourceProfiles.empty();
        }
        List<HostedMcpSourceProfile> resolved = new ArrayList<>(sourceProfiles.size());
        sourceProfiles.forEach((id, profile) -> {
            if (profile == null) {
                throw new IllegalArgumentException("Hosted MCP source profile must not be null: " + id);
            }
            resolved.add(new HostedMcpSourceProfile(
                    id, profile.getConnector(), profile.getConfig(), profile.getDescription()));
        });
        return HostedMcpSourceProfiles.of(resolved);
    }

    @Override
    public String toString() {
        return "HostedMcpProperties[enabled=" + enabled + ", sourceProfileIds=" + sourceProfiles.keySet() + "]";
    }

    /** Operator-provisioned connection settings for one snapshot Source profile. */
    public static final class SourceProfile {
        private String connector;
        private Map<String, Object> config = new LinkedHashMap<>();
        private String description;

        public String getConnector() {
            return connector;
        }

        public void setConnector(String connector) {
            this.connector = connector;
        }

        public Map<String, Object> getConfig() {
            return config;
        }

        public void setConfig(Map<String, Object> config) {
            this.config = config == null ? new LinkedHashMap<>() : new LinkedHashMap<>(config);
        }

        public String getDescription() {
            return description;
        }

        public void setDescription(String description) {
            this.description = description;
        }

        @Override
        public String toString() {
            return "SourceProfile[connector=" + connector + ", configKeys=" + config.keySet() + "]";
        }
    }
}
