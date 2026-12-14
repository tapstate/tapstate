package io.tapstate.control.core;

import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class PipelineRepresentationCanonicalRoundTripTest {

    @Test
    void anonymousAndNamedSyncOutputsKeepCanonicalIdentityOnReadback() {
        PipelineInput input = new PipelineInput(
                "orders_sync", null, List.of("mysql_orders"), null, null,
                Map.of("from", "orders", "sync", List.of(
                        Map.of("source", "mongodb_target", "matchFields", List.of("tenant_id", "order_no"),
                                "matchFieldsByTable", Map.of("archive_orders", List.of("tenant_id", "external_no")),
                                "createMatchIndex", true),
                        Map.of("id", "warehouse", "source", "archive_target", "createMatchIndex", false),
                        Map.of("source", "audit_target", "create_match_index", true))),
                null, null);

        PipelineResource model = new PipelineRepresentation().toModel(input, null);
        String storedHash = CanonicalHash.of(model);
        PipelineResource readback = (PipelineResource) new DslParser()
                .fromTree(new CanonicalWriter().tree(model));
        List<String> authoredIds = ((ServeBlock.Inline) model.serve()).sync().stream()
                .map(SyncElement::id).toList();
        List<String> readbackIds = ((ServeBlock.Inline) readback.serve()).sync().stream()
                .map(SyncElement::id).toList();

        assertThat(readbackIds).containsExactly("sync_1", "warehouse", "sync_3");
        assertThat(authoredIds.get(1)).isEqualTo("warehouse");
        assertThat(CanonicalHash.of(readback))
                .as("canonical readback must preserve the stored hash; sync ids before=%s, after=%s",
                        authoredIds, readbackIds)
                .isEqualTo(storedHash);
        assertThat(readback).isEqualTo(model);
        SyncElement configured = ((ServeBlock.Inline) readback.serve()).sync().getFirst();
        assertThat(configured.matchFields()).containsExactly("tenant_id", "order_no");
        assertThat(configured.matchFieldsByTable()).containsEntry("archive_orders",
                List.of("tenant_id", "external_no"));
        assertThat(configured.createsMatchIndex()).isTrue();
        assertThat(((ServeBlock.Inline) readback.serve()).sync().get(1).createsMatchIndex()).isFalse();
        assertThat(((ServeBlock.Inline) readback.serve()).sync().get(2).createsMatchIndex()).isTrue();

        Map<String, Object> projected = new PipelineRepresentation().toView(model, storedHash,
                List.of(new PipelineSourceSummary("mysql_orders", null, "mysql"))).serve();
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> projectedSync = (List<Map<String, Object>>) projected.get("sync");
        assertThat(projectedSync.getFirst()).containsEntry("matchFields", List.of("tenant_id", "order_no"))
                .containsEntry("matchFieldsByTable", Map.of("archive_orders", List.of("tenant_id", "external_no")))
                .containsEntry("createMatchIndex", true);
        assertThat(projectedSync.get(1)).doesNotContainKeys("matchFields", "matchFieldsByTable", "createMatchIndex");
        assertThat(projectedSync.get(2)).containsEntry("createMatchIndex", true);
    }
}
