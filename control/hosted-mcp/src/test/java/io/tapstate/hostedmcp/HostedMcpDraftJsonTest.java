package io.tapstate.hostedmcp;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.ReadMode;
import io.tapstate.spi.store.PipelineDraft;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HostedMcpDraftJsonTest {

    private final JsonMapper json = HostedMcpDraftJson.strictMapper();

    @Test
    void roundTripsTopLevelSettingsAndLiftsLegacyWizardReadMode() {
        Map<String, Object> wizard = new LinkedHashMap<>();
        wizard.put("related", List.of());
        wizard.put("transforms", List.of());
        wizard.put("readMode", "snapshot_only");

        Map<String, Object> legacyBody = new LinkedHashMap<>();
        legacyBody.put("pipelineId", "orders");
        legacyBody.put("mode", "wizard");
        legacyBody.put("wizard", wizard);

        PipelineDraft lifted = HostedMcpDraftJson.readForCreate(json, legacyBody, "actor");
        assertThat(lifted.settings()).isEqualTo(new PipelineDraft.Settings(ReadMode.SNAPSHOT_ONLY, null, Map.of()));
        Map<String, Object> liftedWire = HostedMcpDraftJson.write(json, lifted);
        assertThat(liftedWire).containsKey("settings");
        @SuppressWarnings("unchecked")
        Map<String, Object> liftedSettings = (Map<String, Object>) liftedWire.get("settings");
        assertThat(liftedSettings)
                .containsEntry("readMode", "snapshot_only")
                .doesNotContainKey("startFrom")
                .doesNotContainKey("sourceStartFrom");

        Map<String, Object> sourceStartFrom = new LinkedHashMap<>();
        sourceStartFrom.put("pg_a", "latest");
        sourceStartFrom.put("pg_b", "2026-12-14T10:00:00+08:00");
        sourceStartFrom.put("pg_blank", "   ");
        sourceStartFrom.put("pg_null", null);

        Map<String, Object> fullBody = new LinkedHashMap<>();
        fullBody.put("pipelineId", "orders");
        fullBody.put("mode", "dag");
        fullBody.put("graph", Map.of("nodes", List.of(), "edges", List.of()));
        fullBody.put("settings", Map.of(
                "readMode", "cdc_only",
                "startFrom", "2026-12-14T08:00:00Z",
                "sourceStartFrom", sourceStartFrom));

        PipelineDraft full = HostedMcpDraftJson.readForReplace(json, fullBody, "orders", 2L, "actor");
        assertThat(full.settings()).isEqualTo(new PipelineDraft.Settings(
                ReadMode.CDC_ONLY, "2026-12-14T08:00:00Z",
                Map.of("pg_a", "latest", "pg_b", "2026-12-14T10:00:00+08:00")));

        Map<String, Object> fullWire = HostedMcpDraftJson.write(json, full);
        @SuppressWarnings("unchecked")
        Map<String, Object> writtenSettings = (Map<String, Object>) fullWire.get("settings");
        assertThat(writtenSettings)
                .containsEntry("readMode", "cdc_only")
                .containsEntry("startFrom", "2026-12-14T08:00:00Z")
                .containsEntry("sourceStartFrom", Map.of(
                        "pg_a", "latest",
                        "pg_b", "2026-12-14T10:00:00+08:00"));

        Map<String, Object> partialBody = new LinkedHashMap<>();
        partialBody.put("pipelineId", "orders");
        partialBody.put("mode", "dag");
        partialBody.put("graph", Map.of("nodes", List.of(), "edges", List.of()));
        partialBody.put("settings", Map.of("startFrom", "earliest"));
        PipelineDraft partial = HostedMcpDraftJson.readForCreate(json, partialBody, "actor");
        assertThat(partial.settings()).isEqualTo(new PipelineDraft.Settings(null, "earliest", Map.of()));
        @SuppressWarnings("unchecked")
        Map<String, Object> partialSettings = (Map<String, Object>) HostedMcpDraftJson.write(json, partial).get("settings");
        assertThat(partialSettings)
                .doesNotContainKey("readMode")
                .containsEntry("startFrom", "earliest")
                .doesNotContainKey("sourceStartFrom");

        Map<String, Object> emptyBody = new LinkedHashMap<>();
        emptyBody.put("pipelineId", "orders");
        emptyBody.put("mode", "dag");
        emptyBody.put("graph", Map.of("nodes", List.of(), "edges", List.of()));
        emptyBody.put("settings", Map.of());
        PipelineDraft empty = HostedMcpDraftJson.readForCreate(json, emptyBody, "actor");
        assertThat(empty.settings()).isNull();
        assertThat(HostedMcpDraftJson.write(json, empty)).doesNotContainKey("settings");
    }

    @Test
    void rejectsMalformedSettingsPayloads() {
        List<Object> badSettings = List.of(
                "not-an-object",
                Map.of("unknown", true),
                Map.of("readMode", 42),
                Map.of("readMode", "bogus"),
                Map.of("sourceStartFrom", "not-an-object"),
                Map.of("sourceStartFrom", Map.of("   ", "latest")),
                Map.of("sourceStartFrom", Map.of("pg_a", 123)));

        for (Object invalid : badSettings) {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("pipelineId", "orders");
            body.put("mode", "dag");
            body.put("graph", Map.of("nodes", List.of(), "edges", List.of()));
            body.put("settings", invalid);
            assertThatThrownBy(() -> HostedMcpDraftJson.readForCreate(json, body, "actor"))
                    .as("settings=%s", invalid)
                    .isInstanceOf(TapstateException.class);
        }
    }
}
