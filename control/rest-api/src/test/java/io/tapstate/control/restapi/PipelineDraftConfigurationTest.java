package io.tapstate.control.restapi;

import io.tapstate.control.core.ApplyService;
import io.tapstate.control.core.ArtifactQueryService;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.control.core.PlanAdvisories;
import io.tapstate.control.core.SchemaDerivation;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.TapstatePrincipal;
import io.tapstate.control.core.VerifiedToken;
import io.tapstate.core.catalog.TapstateCatalog;
import io.tapstate.messages.MessageCatalog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.security.core.context.SecurityContextHolder;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class PipelineDraftConfigurationTest {
    private static final String FLOW = "order_lines";
    private static final String FINGERPRINT = "candidateFingerprint";
    private final PipelineApiTest.FakeArtifactStore artifacts = new PipelineApiTest.FakeArtifactStore();
    private final PipelineApiTest.FakePipelineDraftStore drafts = new PipelineApiTest.FakePipelineDraftStore(artifacts);
    private PipelineDraftController controller;

    @BeforeEach
    void setUp() {
        artifacts.seed("""
                version: tapstate/v1
                kind: source
                id: shop
                connector: mysql
                mode: cdc
                tables: [orders]
                """);
        artifacts.seed("""
                version: tapstate/v1
                kind: source
                id: warehouse
                connector: mongodb
                """);
        var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
        var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, new EmptySchemaStore(),
                PlanAdvisories.none(), SchemaDerivation.none());
        var service = new PipelineDraftService(drafts, new ArtifactQueryService(artifacts), audit, apply);
        var beans = new StaticListableBeanFactory();
        beans.addBean("drafts", service);
        controller = new PipelineDraftController(beans.getBeanProvider(PipelineDraftService.class), new ObjectMapper(),
                beans.getBeanProvider(io.tapstate.control.core.DraftNodeModels.class), MessageCatalog.bundled());
        SecurityContextHolder.getContext().setAuthentication(new TapstateAuthentication(
                TapstatePrincipal.machineToken(new VerifiedToken("author", Scope.WRITE))));
    }

    @AfterEach
    void clearCaller() {
        SecurityContextHolder.clearContext();
    }

    @Test
    void checkingAnUnsavedRepairLeavesTheStoredConflictAndItsIdentityIntact() {
        var unwind = Map.of("id", "expand-node", "type", "unwind", "metadata", Map.of("stepId", "expanded"),
                "config", Map.of("path", "items", "include_array_index", "ordinal", "element_type", "string"));
        controller.create(FLOW, draft(unwind, Map.of(), Map.of("writeMode", "append")));
        var original = drafts.get(FLOW).orElseThrow();
        var saved = controller.preview(FLOW, Map.of("revision", 1, "configurationCheck", true));
        assertThat(saved).containsEntry("revision", 1L).containsEntry("pipelineId", FLOW)
                .containsKey(FINGERPRINT).doesNotContainKeys("dsl", "artifact");
        assertThat((Map<String, String>) saved.get("dependencyVersions")).containsOnlyKeys("shop", "warehouse");
        var finding = onlyFinding(saved);
        assertThat(finding).containsEntry("code", "TS0010025").containsEntry("behavior", "BLOCK");
        assertThat((String) finding.get("solution")).contains("upsert");
        assertThat(subject(finding)).containsEntry("step", "expanded").containsEntry("nodeId", "expand-node")
                .containsEntry("target", "sink");

        var fixed = draft(unwind, Map.of(), Map.of("writeMode", "upsert"));
        var report = controller.preview(FLOW, Map.of("revision", 1, "configurationCheck", true, "candidate", fixed));
        assertThat(report).containsEntry("findings", List.of()).containsKey(FINGERPRINT)
                .doesNotContainEntry(FINGERPRINT, saved.get(FINGERPRINT));
        assertThat(drafts.get(FLOW)).contains(original);
        assertThat(artifacts.get(FLOW)).isEmpty();
        assertThat(controller.preview(FLOW, Map.of("revision", 1, "configurationCheck", true))).isEqualTo(saved);
    }

    @Test
    void fixingAggregateLoadPolicyRevealsTheSeparateSourceOverrideAtItsOwnNode() {
        var aggregate = Map.of("id", "totals", "type", "aggregate", "metadata", Map.of("stepId", "by_region"),
                "config", Map.of("key", List.of("id"), "groupBy", Map.of("region", "$region"),
                        "fields", Map.of("orders_count", Map.of("count", true))));
        var direct = Map.of("sourceSrs", false);
        controller.create(FLOW, draft(aggregate, direct, Map.of()));
        var load = onlyFinding(controller.preview(FLOW, Map.of("revision", 1, "configurationCheck", true)));
        assertThat(load).containsEntry("code", "TS0500012");
        assertThat(subject(load)).containsEntry("path", "on_full_load").containsEntry("nodeId", "totals")
                .containsEntry("target", "sink").containsEntry("step", "by_region");
        var candidate = draft(aggregate, direct, Map.of("onFullLoad", "clear"));
        var source = onlyFinding(controller.preview(FLOW,
                Map.of("revision", 1, "configurationCheck", true, "candidate", candidate)));
        assertThat(source).containsEntry("code", "TS0350018");
        assertThat(subject(source)).containsEntry("source", "shop").containsEntry("nodeId", "input")
                .containsEntry("operator", "aggregate");
    }

    private static Map<String, Object> draft(Map<String, ?> step, Map<String, ?> metadata, Map<String, ?> target) {
        var input = Map.of("id", "input", "type", "source", "sourceId", "shop", "table", "orders", "metadata", metadata);
        var sink = Map.of("id", "sink", "type", "target", "sourceId", "warehouse", "table", "lines", "config", target);
        return Map.of("pipelineId", FLOW, "mode", "dag", "graph", Map.of(
                "nodes", List.of(input, step, sink),
                "edges", List.of(Map.of("id", "in", "source", "input", "target", step.get("id")),
                        Map.of("id", "out", "source", step.get("id"), "target", "sink")),
                "viewport", Map.of("x", 0, "y", 0, "zoom", 1)));
    }

    private static Map<String, Object> onlyFinding(Map<String, Object> report) {
        var findings = (List<Map<String, Object>>) report.get("findings");
        assertThat(findings).hasSize(1);
        return findings.getFirst();
    }

    private static Map<String, Object> subject(Map<String, Object> finding) {
        return (Map<String, Object>) finding.get("subject");
    }
}
