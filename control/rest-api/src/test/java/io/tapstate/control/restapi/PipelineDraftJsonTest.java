package io.tapstate.control.restapi;

import io.tapstate.core.model.ReadMode;
import io.tapstate.spi.store.PipelineDraft;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PipelineDraftJsonTest {

    private final ObjectMapper json = new ObjectMapper();

    @Test
    void roundTripsTopLevelSettingsAndLiftsLegacyWizardReadMode() {
        var wizard = new java.util.LinkedHashMap<String, Object>();
        wizard.put("related", List.of());
        wizard.put("transforms", List.of());
        var body = new java.util.LinkedHashMap<String, Object>();
        body.put("pipelineId", "orders");
        body.put("mode", "wizard");
        body.put("wizard", wizard);

        var legacy = PipelineDraftJson.read(json, body, "orders", 1, "author");
        assertThat(legacy.wizard().readMode()).isNull();
        assertThat(legacy.settings()).isNull();
        var legacyWire = PipelineDraftJson.write(json, legacy);
        assertThat(((Map<?, ?>) legacyWire.get("wizard")).containsKey("readMode")).isFalse();
        assertThat(legacyWire).doesNotContainKey("settings");

        wizard.put("readMode", "snapshot_only");
        var selected = PipelineDraftJson.read(json, body, "orders", 1, "author");
        assertThat(selected.wizard().readMode()).isEqualTo(ReadMode.SNAPSHOT_ONLY);
        assertThat(selected.settings()).isEqualTo(new PipelineDraft.Settings(ReadMode.SNAPSHOT_ONLY, null, Map.of()));
        var selectedWire = PipelineDraftJson.write(json, selected);
        assertThat(asMap(selectedWire.get("wizard"))).containsEntry("readMode", "snapshot_only");
        assertThat(asMap(selectedWire.get("settings"))).containsEntry("readMode", "snapshot_only");

        wizard.remove("readMode");
        Map<String, Object> sourceStartFrom = new java.util.LinkedHashMap<>();
        sourceStartFrom.put("pg_a", "latest");
        sourceStartFrom.put("pg_b", "2026-12-14T08:00:00+08:00");
        sourceStartFrom.put("pg_blank", "  ");
        sourceStartFrom.put("pg_null", null);
        body.put("settings", Map.of(
                "readMode", "cdc_only",
                "startFrom", "2026-12-14T10:00:00Z",
                "sourceStartFrom", sourceStartFrom));
        var topLevel = PipelineDraftJson.read(json, body, "orders", 1, "author");
        assertThat(topLevel.settings()).isEqualTo(new PipelineDraft.Settings(
                ReadMode.CDC_ONLY, "2026-12-14T10:00:00Z",
                Map.of("pg_a", "latest", "pg_b", "2026-12-14T08:00:00+08:00")));
        var topLevelWire = asMap(PipelineDraftJson.write(json, topLevel).get("settings"));
        assertThat(topLevelWire)
                .containsEntry("readMode", "cdc_only")
                .containsEntry("startFrom", "2026-12-14T10:00:00Z")
                .containsEntry("sourceStartFrom", Map.of("pg_a", "latest", "pg_b", "2026-12-14T08:00:00+08:00"));

        body.put("settings", Map.of("startFrom", "earliest"));
        var startOnly = PipelineDraftJson.read(json, body, "orders", 1, "author");
        assertThat(startOnly.settings()).isEqualTo(new PipelineDraft.Settings(null, "earliest", Map.of()));
        var startOnlyWire = asMap(PipelineDraftJson.write(json, startOnly).get("settings"));
        assertThat(startOnlyWire)
                .doesNotContainKey("readMode")
                .containsEntry("startFrom", "earliest")
                .doesNotContainKey("sourceStartFrom");

        for (Object invalid : List.of(
                "not-an-object",
                Map.of("unknown", true),
                Map.of("readMode", 99),
                Map.of("readMode", "bogus_mode"),
                Map.of("sourceStartFrom", "not-an-object"),
                Map.of("sourceStartFrom", Map.of(" ", "latest")),
                Map.of("sourceStartFrom", Map.of("pg_a", 7)))) {
            body.put("settings", invalid);
            assertThatThrownBy(() -> PipelineDraftJson.read(json, body, "orders", 1, "author"))
                    .as("settings=%s", invalid)
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void roundTripsASoftDeleteColumnBesideExistingFieldNames() {
        Map<String, Object> authored = Map.of("id", "mark-deleted", "type", "map",
                "fields", Map.of("softDelete", "$flag"), "softDelete", "is_deleted");
        Map<String, Object> body = Map.of("pipelineId", "orders", "mode", "wizard",
                "wizard", Map.of("related", List.of(), "transforms", List.of(authored)));

        PipelineDraft draft = PipelineDraftJson.read(json, body, "orders", 1, "author");
        assertThat(draft.wizard().transforms().getFirst())
                .isEqualTo(new PipelineDraft.Transform("mark-deleted", "map", Map.of("softDelete", "$flag"),
                        "is_deleted"));

        Map<?, ?> wire = (Map<?, ?>) PipelineDraftJson.write(json, draft).get("wizard");
        assertThat(wire.get("transforms")).isEqualTo(List.of(authored));
    }

    @Test
    void clearsBlankMarkersInAllWizardTransformLists() {
        var blank = Map.of("id", "mark-deleted", "type", "map", "fields", Map.of(), "softDelete", "\t \u00A0\uFEFF");
        var padded = Map.of("id", "mark-padded", "type", "map", "fields", Map.of("is_deleted", "$flag"),
                "softDelete", " is_deleted ");
        var root = Map.of("id", "root", "preTransforms", List.of(blank));
        var related = Map.of("id", "items", "parentId", "root", "relation", Map.of("shape", "object", "on", List.of()),
                "preTransforms", List.of(blank));
        var body = Map.of("pipelineId", "orders", "mode", "wizard", "wizard", Map.of("root", root,
                "related", List.of(related), "transforms", List.of(blank, padded)));

        var wizard = PipelineDraftJson.read(json, body, "orders", 1, "author").wizard();
        assertThat(wizard.root().preTransforms().getFirst().softDelete()).isNull();
        assertThat(wizard.related().getFirst().preTransforms().getFirst().softDelete()).isNull();
        assertThat(wizard.transforms()).extracting(PipelineDraft.Transform::softDelete)
                .containsExactly(null, " is_deleted ");
    }

    @Test
    void refusesNonStringMarkersAndExactFieldCollisions() {
        var fields = Map.of(" is_deleted ", "$flag");
        for (Object invalid : List.of(false, 7, List.of("flag"), " is_deleted ")) {
            var transform = Map.of("id", "map", "type", "map", "fields", fields, "softDelete", invalid);
            var body = Map.of("pipelineId", "orders", "mode", "wizard", "wizard",
                    Map.of("related", List.of(), "transforms", List.of(transform)));

            assertThatThrownBy(() -> PipelineDraftJson.read(json, body, "orders", 1, "author"))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("softDelete");
        }
    }

    @Test
    void readsAndWritesRollupFieldsOnALowerCaseRollupRelation() {
        Map<String, Object> rollup = Map.of("item_count", Map.of("count", true));
        Map<String, Object> body = Map.of(
                "pipelineId", "orders",
                "mode", "wizard",
                "name", "Orders",
                "wizard", Map.of(
                        "root", Map.of("id", "orders", "sourceId", "mysql", "table", "orders",
                                "key", List.of("id"), "preTransforms", List.of()),
                        "related", List.of(Map.of(
                                "id", "items", "parentId", "orders", "sourceId", "mysql", "table", "order_items",
                                "relation", Map.of(
                                        "on", List.of(Map.of("childField", "order_id", "parentField", "id")),
                                        "shape", "rollup", "key", List.of(), "arrayKey", List.of("item_id"),
                                        "rollup", rollup, "trackKeyChanges", false),
                                "preTransforms", List.of())),
                        "transforms", List.of()));

        PipelineDraft draft = PipelineDraftJson.read(json, body, "orders", 1, "author");
        PipelineDraft.Relation relation = draft.wizard().related().getFirst().relation();

        assertThat(relation.shape()).isEqualTo(PipelineDraft.Shape.ROLLUP);
        assertThat(relation.path()).isNull();
        assertThat(relation.rollup()).isEqualTo(rollup);
        assertThat(relation.trackKeyChanges()).isFalse();

        Map<?, ?> wire = (Map<?, ?>) PipelineDraftJson.write(json, draft).get("wizard");
        Map<?, ?> wireRelation = (Map<?, ?>) ((Map<?, ?>) ((List<?>) wire.get("related")).getFirst()).get("relation");
        assertThat(wireRelation.get("shape")).isEqualTo("rollup");
        assertThat(wireRelation.get("rollup")).isEqualTo(rollup);
        assertThat(wireRelation.get("trackKeyChanges")).isEqualTo(false);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object value) {
        return (Map<String, Object>) value;
    }
}
