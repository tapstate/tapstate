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
    void roundTripsOnlyTheOptInWizardReadMode() {
        var wizard = new java.util.LinkedHashMap<String, Object>();
        wizard.put("related", List.of());
        wizard.put("transforms", List.of());
        var body = Map.of("pipelineId", "orders", "mode", "wizard", "wizard", wizard);

        var legacy = PipelineDraftJson.read(json, body, "orders", 1, "author");
        assertThat(legacy.wizard().readMode()).isNull();
        assertThat(((Map<?, ?>) PipelineDraftJson.write(json, legacy).get("wizard")).containsKey("readMode")).isFalse();

        wizard.put("readMode", "snapshot_only");
        var selected = PipelineDraftJson.read(json, body, "orders", 1, "author");
        assertThat(selected.wizard().readMode()).isEqualTo(ReadMode.SNAPSHOT_ONLY);
        assertThat(((Map<?, ?>) PipelineDraftJson.write(json, selected).get("wizard")).get("readMode"))
                .isEqualTo("snapshot_only");

        wizard.put("readMode", "cdc_only");
        assertThatThrownBy(() -> PipelineDraftJson.read(json, body, "orders", 1, "author"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("readMode");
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
}
