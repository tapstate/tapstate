package io.tapstate.control.restapi;

import io.tapstate.control.core.ApplyService;
import io.tapstate.control.core.ArtifactQueryService;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.ConnectorDetail;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.DeploymentProfile;
import io.tapstate.control.core.PipelineDraftError;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.control.core.PlanAdvisories;
import io.tapstate.control.core.ResourceAttributionPolicy;
import io.tapstate.control.core.SchemaDerivation;
import io.tapstate.control.core.SpecSource;
import io.tapstate.control.core.StateDatabasePolicy;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.TapstatePrincipal;
import io.tapstate.control.core.VerifiedToken;
import io.tapstate.core.catalog.TapstateCatalog;
import io.tapstate.core.common.TapstateException;
import io.tapstate.messages.MessageCatalog;
import io.tapstate.spi.store.IoError;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.security.core.context.SecurityContextHolder;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

class PipelineDraftConfigurationTest {
    private static final String FLOW = "order_lines";
    private static final String FINGERPRINT = "candidateFingerprint";
    private final PipelineApiTest.FakeArtifactStore artifacts = new PipelineApiTest.FakeArtifactStore();
    private final PipelineApiTest.FakePipelineDraftStore drafts = new PipelineApiTest.FakePipelineDraftStore(artifacts);
    private PipelineDraftController controller;
    private TapstateException schemaFailure;
    private final Map<String, io.tapstate.spi.store.DiscoveredSourceModel> sourceModels = new LinkedHashMap<>();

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
        var spec = SpecSource.of("hash", """
                {"configOptions":{"node":{"properties":{
                  "preImage":{"type":"boolean"},"callbackToken":{"type":"string","writeOnly":true}
                }}}}
                """);
        var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, new io.tapstate.spi.store.SchemaStore() {
                    public void save(io.tapstate.spi.store.DiscoveredSourceModel model) { throw new AssertionError("read only schema fixture"); }
                    public java.util.Optional<io.tapstate.spi.store.DiscoveredSourceModel> get(String id) {
                        if (schemaFailure != null) throw schemaFailure;
                        return java.util.Optional.ofNullable(sourceModels.get(id));
                    }
                },
                PlanAdvisories.none(), SchemaDerivation.none(), null, ResourceAttributionPolicy.onPrem(),
                StateDatabasePolicy.ON_PREM, DeploymentProfile.ON_PREM, id -> new ConnectorDetail(id, id, "", "database",
                        List.of(), "", false, false, "", List.of(), spec, true));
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

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"table,true", "tables,true", "typed,true", "table,false", "tables,false", "typed,false"})
    void invalidDirectCopySelectorsRefuseBeforeRetainedKeysCanBeDetached(String form, boolean retained) throws Exception {
        var config = form.equals("tables") ? Map.<String, Object>of("tables", List.of("/[private-/"))
                : form.equals("typed") ? Map.<String, Object>of("tables", List.of(Map.of("table", "[private-", "tableKind", "regex"))) : Map.<String, Object>of();
        var source = Map.of("id", "input", "type", "source", "sourceId", "shop", "table", "/[private-/", "config", config);
        var target = new LinkedHashMap<String, Object>(Map.of("id", "output", "type", "target", "sourceId", "warehouse", "table", "live_orders",
                "config", Map.of("rename", Map.of("prefix", "live_"))));
        if (retained) {
            target.put("config", Map.of("rename", Map.of("prefix", "live_"), "matchFieldsByTable", Map.of("live_orders", List.of("external_no"))));
            target.put("metadata", Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "live_orders"))));
        }
        var candidate = Map.<String, Object>of("pipelineId", FLOW, "mode", "dag", "graph", Map.of("nodes", List.of(source, target),
                "edges", List.of(Map.of("id", "out", "source", "input", "target", "output")),
                "viewport", Map.of("x", 0, "y", 0, "zoom", 1)));
        controller.create(FLOW, candidate);
        var saved = drafts.get(FLOW).orElseThrow();
        var mvc = org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(controller)
                .setCustomHandlerMapping(() -> {
                    var mapping = new org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping();
                    mapping.setPathPrefixes(Map.of("/api", org.springframework.web.method.HandlerTypePredicate.forAnnotation(org.springframework.web.bind.annotation.RestController.class)));
                    return mapping;
                }).setControllerAdvice(new ApiExceptionHandler(MessageCatalog.bundled())).build();
        var mapper = new ObjectMapper();
        for (boolean transientCandidate : List.of(false, true)) {
            var request = new LinkedHashMap<String, Object>();
            request.put("revision", 1); request.put("configurationCheck", true);
            if (transientCandidate) request.put("candidate", candidate);
            var checked = mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post("/api/pipelines/" + FLOW + "/draft:preview")
                    .contentType(org.springframework.http.MediaType.APPLICATION_JSON).content(mapper.writeValueAsString(request))).andReturn();
            assertInvalidDirectSelector(checked, mapper);
            assertThat(drafts.get(FLOW)).contains(saved);
            assertThat(artifacts.get(FLOW)).isEmpty();
        }
        var publication = mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post("/api/pipelines/" + FLOW + "/draft:publish")
                .contentType(org.springframework.http.MediaType.APPLICATION_JSON).content(mapper.writeValueAsString(Map.of("revision", 1)))).andReturn();
        assertInvalidDirectSelector(publication, mapper);
        assertThat(drafts.get(FLOW)).contains(saved);
        assertThat(artifacts.get(FLOW)).isEmpty();
        var repairedSource = new LinkedHashMap<String, Object>(source);
        repairedSource.put("table", "/orders/");
        repairedSource.put("config", Map.of("tables", List.of("/orders/")));
        var repairedGraph = new LinkedHashMap<>((Map<String, Object>) candidate.get("graph"));
        repairedGraph.put("nodes", List.of(repairedSource, target));
        var repaired = new LinkedHashMap<>(candidate);
        repaired.put("graph", repairedGraph);
        var accepted = mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post("/api/pipelines/" + FLOW + "/draft:preview")
                .contentType(org.springframework.http.MediaType.APPLICATION_JSON).content(mapper.writeValueAsString(
                        Map.of("revision", 1, "configurationCheck", true, "candidate", repaired)))).andReturn();
        assertThat(accepted.getResponse().getStatus()).isEqualTo(200);
        assertThat(mapper.readValue(accepted.getResponse().getContentAsString(), Map.class)).containsEntry("findings", List.of());
        assertThat(drafts.get(FLOW)).contains(saved);
        assertThat(artifacts.get(FLOW)).isEmpty();
    }

    private static void assertInvalidDirectSelector(org.springframework.test.web.servlet.MvcResult result,
            ObjectMapper mapper) throws Exception {
        String reason = "source.tables contains an invalid regex";
        var params = Map.<String, Object>of("id", FLOW, "reason", reason);
        var response = result.getResponse();
        assertThat(response.getStatus()).isEqualTo(400);
        assertThat(mapper.readValue(response.getContentAsString(), Map.class))
                .containsEntry("code", PipelineDraftError.INVALID.code())
                .containsEntry("params", params)
                .containsEntry("message", MessageCatalog.bundled().render(PipelineDraftError.INVALID, params).message());
        assertThat(result.getResolvedException()).isInstanceOfSatisfying(TapstateException.class, failure -> {
            assertThat(failure.code()).isEqualTo(PipelineDraftError.INVALID);
            assertThat(failure.getCause()).isInstanceOfSatisfying(TapstateException.class, cause -> {
                assertThat(cause.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
                assertThat(cause.args()).containsEntry("reason", reason);
                assertThat(cause.getCause()).isInstanceOf(java.util.regex.PatternSyntaxException.class);
            });
        });
        assertThat(response.getContentAsString()).doesNotContain("private-", "Unclosed", "PatternSyntaxException");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"src", "old_orders"})
    void configurationHttpChecksUseTheSameCapturedNestRootAsPreviewAndPublication(String removed) throws Exception {
        checkCapturedNestConfiguration(removed, false, false);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"src,false", "old_orders,false", "src,true", "old_orders,true"})
    void configurationRetainsCapturedNestRootsWithAnIndependentSibling(String removed, boolean siblingDiscovered) throws Exception {
        checkCapturedNestConfiguration(removed, true, siblingDiscovered);
    }

    private void assertSchemaReadFailures(org.springframework.test.web.servlet.MockMvc mvc, String endpoint,
            ObjectMapper mapper, Map<String, ?> candidate, io.tapstate.spi.store.PipelineDraft saved) throws Exception {
        var failures = Map.<IoError, Map<String, Object>>of(
                IoError.STORE_UNAVAILABLE, Map.of("detail", "offline"),
                IoError.SCHEMA_READ_CONTENTION, Map.of("connectionId", "src"),
                IoError.STORE_UNAUTHORIZED, Map.of(),
                IoError.CACHE_BUSINESS_FENCED, Map.of(),
                IoError.DOCUMENT_UNREADABLE, Map.of("id", "src", "field", "tables"));
        for (var code : failures.keySet()) {
            var params = failures.get(code);
            schemaFailure = new TapstateException(code, params, new IllegalStateException("private-driver-detail"));
            for (boolean checkOnly : List.of(true, false)) {
                for (boolean transientCandidate : List.of(false, true)) {
                    var request = new LinkedHashMap<String, Object>();
                    request.put("revision", 1);
                    if (checkOnly) request.put("configurationCheck", true);
                    if (transientCandidate) request.put("candidate", candidate);
                    var failed = mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(endpoint)
                            .contentType(org.springframework.http.MediaType.APPLICATION_JSON).content(mapper.writeValueAsString(request))).andReturn();
                    assertThat(failed.getResolvedException()).as("check=%s candidate=%s", checkOnly, transientCandidate).isSameAs(schemaFailure);
                    var response = failed.getResponse();
                    assertThat(response.getStatus()).isEqualTo(500);
                    assertThat(mapper.readValue(response.getContentAsString(), Map.class)).containsEntry("code", code.code())
                            .containsEntry("params", params).containsEntry("message", MessageCatalog.bundled().render(code, params).message());
                    assertThat(response.getContentAsString()).doesNotContain("private-driver-detail");
                    assertThat(drafts.get(FLOW)).contains(saved);
                    assertThat(artifacts.get(FLOW)).isEmpty();
                }
            }
        }
        schemaFailure = null;
    }

    private void checkCapturedNestConfiguration(String removed, boolean sibling, boolean siblingDiscovered) throws Exception {
        artifacts.seed("""
                version: tapstate/v1
                kind: source
                id: src
                connector: mysql
                mode: cdc
                tables: [old_orders, /old_.*/]
                """);
        if (sibling) artifacts.seed("""
                version: tapstate/v1
                kind: source
                id: sibling
                connector: mysql
                mode: cdc
                tables: [orders, /ord.*/]
                """);
        var nodes = new java.util.ArrayList<Map<String, Object>>(List.of(
                Map.of("id", "input", "type", "source", "sourceId", "src", "table", "/old_.*/", "metadata", Map.of("sourceSrs", true)),
                Map.of("id", "nested", "type", "nest", "config", Map.of("from", Map.of("root", "src"),
                        "root", Map.of("from", "root", "key", List.of("id"), "embed", List.of()))),
                Map.of("id", "output", "type", "target", "sourceId", "warehouse", "table", "old_orders", "config",
                        Map.of("rename", Map.of("replace", Map.of("from", removed, "to", ""))))));
        var edges = new java.util.ArrayList<Map<String, Object>>(List.of(
                Map.of("id", "i-n", "source", "input", "target", "nested"),
                Map.of("id", "n-o", "source", "nested", "target", "output")));
        if (sibling) {
            nodes.set(2, new LinkedHashMap<>(nodes.get(2)));
            nodes.get(2).put("metadata", Map.of("retainedTableNames", List.of(
                    Map.of("sourceTable", "detached", "targetTable", "detached"))));
            nodes.add(Map.of("id", "sibling-input", "type", "source", "sourceId", "sibling", "table", "/ord.*/",
                    "metadata", Map.of("sourceSrs", true)));
            nodes.add(Map.of("id", "sibling-view", "type", "view", "metadata", Map.of("viewId", "independent"),
                    "config", Map.of("primaryKey", "id")));
            edges.add(Map.of("id", "s-v", "source", "sibling-input", "target", "sibling-view"));
        }
        var candidate = Map.of("pipelineId", FLOW, "mode", "dag", "graph", Map.of("nodes", nodes, "edges", edges, "viewport", Map.of("x", 0, "y", 0, "zoom", 1)));
        controller.create(FLOW, candidate);
        var saved = drafts.get(FLOW).orElseThrow();
        var mvc = org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(controller)
                .setCustomHandlerMapping(() -> {
                    var mapping = new org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping();
                    mapping.setPathPrefixes(Map.of("/api", org.springframework.web.method.HandlerTypePredicate.forAnnotation(org.springframework.web.bind.annotation.RestController.class)));
                    return mapping;
                }).setControllerAdvice(new ApiExceptionHandler(MessageCatalog.bundled())).build();
        var mapper = new ObjectMapper();
        String endpoint = "/api/pipelines/" + FLOW + "/draft:preview";
        for (boolean transientCandidate : List.of(false, true)) {
            var request = new LinkedHashMap<String, Object>();
            request.put("revision", 1); request.put("configurationCheck", true);
            if (transientCandidate) request.put("candidate", candidate);
            var offline = mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(endpoint)
                    .contentType(org.springframework.http.MediaType.APPLICATION_JSON).content(mapper.writeValueAsString(request))).andReturn().getResponse();
            assertThat(offline.getStatus()).as("offline configuration candidate=%s", transientCandidate).isEqualTo(removed.equals("src") ? 400 : 200);
        }
        sourceModels.put("src", new io.tapstate.spi.store.DiscoveredSourceModel("src", "mysql", 1L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("old_orders", List.of(
                        new io.tapstate.spi.store.SourceField("id", "int", io.tapstate.core.common.TapstateType.INT64)), List.of("id"), List.of())))));
        if (siblingDiscovered) sourceModels.put("sibling", new io.tapstate.spi.store.DiscoveredSourceModel("sibling", "mysql", 1L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders", List.of(
                        new io.tapstate.spi.store.SourceField("id", "int", io.tapstate.core.common.TapstateType.INT64)), List.of("id"), List.of())))));
        int expected = removed.equals("src") ? 200 : 400;
        if (!sibling && expected == 200) {
            assertSchemaReadFailures(mvc, endpoint, mapper, candidate, saved);
        }
        for (boolean transientCandidate : List.of(false, true)) {
            var request = new LinkedHashMap<String, Object>(); request.put("revision", 1);
            if (transientCandidate) request.put("candidate", candidate);
            var preview = mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(endpoint)
                    .contentType(org.springframework.http.MediaType.APPLICATION_JSON).content(mapper.writeValueAsString(request))).andReturn();
            assertThat(preview.getResponse().getStatus()).as("normal preview candidate=%s", transientCandidate).isEqualTo(expected);
            request.put("configurationCheck", true);
            var checked = mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(endpoint)
                    .contentType(org.springframework.http.MediaType.APPLICATION_JSON).content(mapper.writeValueAsString(request))).andReturn();
            assertThat(checked.getResponse().getStatus()).as("configuration check candidate=%s", transientCandidate).isEqualTo(expected);
            var body = mapper.readValue(checked.getResponse().getContentAsString(), Map.class);
            if (expected == 200) {
                assertThat(body).containsEntry("findings", List.of());
                assertThat(mapper.readValue(preview.getResponse().getContentAsString(), Map.class).get("dsl").toString()).contains("src.old_orders");
            } else {
                assertThat(body).containsEntry("code", PipelineDraftError.INVALID.code());
                assertThat(checked.getResolvedException()).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(PipelineDraftError.INVALID);
                    assertThat(failure.getCause()).isInstanceOfSatisfying(TapstateException.class, cause ->
                            assertThat(cause.code()).isEqualTo(io.tapstate.core.dsl.DslError.ILLEGAL_VALUE));
                });
            }
            assertThat(drafts.get(FLOW)).contains(saved);
            assertThat(artifacts.get(FLOW)).isEmpty();
        }
        var publication = mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(
                "/api/pipelines/" + FLOW + "/draft:publish").contentType(org.springframework.http.MediaType.APPLICATION_JSON)
                .content(mapper.writeValueAsString(Map.of("revision", 1)))).andReturn().getResponse();
        assertThat(publication.getStatus()).isEqualTo(expected);
        if (expected == 200) assertThat(new io.tapstate.core.model.canonical.CanonicalWriter().write(artifacts.get(FLOW).orElseThrow())).contains("src.old_orders");
        else {
            assertThat(mapper.readValue(publication.getContentAsString(), Map.class)).containsEntry("code", io.tapstate.core.dsl.DslError.ILLEGAL_VALUE.code());
            assertThat(artifacts.get(FLOW)).isEmpty();
            assertThat(drafts.get(FLOW)).contains(saved);
        }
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
        var aggregate = aggregateNode();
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
        assertThat((Map<String, Object>) source.get("params")).containsEntry("node", "shop");
        assertThat(subject(source)).containsEntry("source", "shop").doesNotContainKey("node")
                .containsEntry("nodeId", "input")
                .containsEntry("operator", "aggregate");
    }

    @Test
    void keepsTheSourceBindingSeparateFromTheCanvasNodeId() {
        var draft = draft(aggregateNode(), Map.of("sourceSrs", false, "sourceAlias", "orders_input"),
                Map.of("onFullLoad", "clear"));
        controller.create(FLOW, draft);
        var source = onlyFinding(check(draft));
        assertThat(source).containsEntry("code", "TS0350018");
        assertThat((Map<String, Object>) source.get("params")).containsEntry("node", "orders_input");
        assertThat(subject(source)).containsEntry("source", "shop").doesNotContainKey("node")
                .containsEntry("nodeId", "input");
    }

    @Test
    void omittedSettingsKeepTheSavedSnapshotModeWhileExplicitSettingsReplaceIt() {
        var candidate = draft(aggregateNode(), Map.of("sourceSrs", false), Map.of("onFullLoad", "clear"));
        var original = new LinkedHashMap<>(candidate);
        original.put("settings", Map.of("readMode", "snapshot_only"));
        controller.create(FLOW, original);
        var saved = controller.preview(FLOW, Map.of("revision", 1, "configurationCheck", true));
        assertThat(saved).containsEntry("findings", List.of());
        assertThat(check(candidate)).containsEntry("findings", List.of());
        assertThat(previewDsl(candidate)).contains("snapshot_only");

        var changed = new LinkedHashMap<>(candidate);
        changed.put("settings", Map.of("readMode", "cdc_only"));
        assertThat(onlyFinding(check(changed))).containsEntry("code", "TS0350018");
        changed.put("settings", null);
        assertThat(onlyFinding(check(changed))).containsEntry("code", "TS0350018");
        changed.put("settings", Map.of());
        assertThat(onlyFinding(check(changed))).containsEntry("code", "TS0350018");
        assertThat(controller.preview(FLOW, Map.of("revision", 1, "configurationCheck", true))).isEqualTo(saved);
    }

    @Test
    void previewRetainsSavedSourceStartPointsOnlyWhenSettingsAreOmitted() {
        var candidate = wizard(List.of(), Map.of("sourceId", "warehouse", "table", "lines"));
        var original = new LinkedHashMap<>(candidate);
        String start = "2026-12-14T08:00:00+08:00";
        original.put("settings", Map.of("readMode", "cdc_only", "sourceStartFrom", Map.of("shop", start)));
        controller.create(FLOW, original);
        assertThat(previewDsl(candidate)).contains("cdc_only", start);
        var cleared = new LinkedHashMap<>(candidate);
        cleared.put("settings", null);
        assertThat(previewDsl(cleared)).doesNotContain("cdc_only", start);
    }

    @Test
    void savingTheCheckedCandidatePreservesOmittedSettingsAndResetsExplicitNull() {
        var candidate = draft(aggregateNode(), Map.of("sourceSrs", false), Map.of("onFullLoad", "clear"));
        var original = new LinkedHashMap<>(candidate);
        original.put("settings", Map.of("readMode", "snapshot_only"));
        var created = controller.create(FLOW, original);
        assertThat(check(candidate)).containsEntry("findings", List.of());
        var saved = controller.replace(FLOW, created.getHeaders().getETag(), candidate);
        assertThat(saved.getBody()).containsEntry("settings", original.get("settings"));
        assertThat(controller.preview(FLOW, Map.of("revision", 2, "configurationCheck", true)))
                .containsEntry("findings", List.of());
        var reset = new LinkedHashMap<>(candidate);
        reset.put("settings", null);
        controller.replace(FLOW, saved.getHeaders().getETag(), reset);
        assertThat(onlyFinding(controller.preview(FLOW, Map.of("revision", 3, "configurationCheck", true))))
                .containsEntry("code", "TS0350018");
    }

    @Test
    void legacyReadModePreservesSavedStartPointsInPreviewAndReplacement() {
        var candidate = wizard(List.of(), Map.of("sourceId", "warehouse", "table", "lines"));
        ((Map<String, Object>) candidate.get("wizard")).put("readMode", "cdc_only");
        var original = new LinkedHashMap<>(candidate);
        String start = "2026-12-14T08:00:00+08:00";
        original.put("settings", Map.of("readMode", "cdc_only", "sourceStartFrom", Map.of("shop", start)));
        var created = controller.create(FLOW, original);
        assertThat(previewDsl(candidate)).contains("cdc_only", start);
        var saved = controller.replace(FLOW, created.getHeaders().getETag(), candidate);
        assertThat(saved.getBody()).containsEntry("settings", original.get("settings"));
    }

    @Test
    void identicalEditsBasedOnDifferentSettingsHaveDifferentFingerprints() {
        var candidate = draft(aggregateNode(), Map.of("sourceSrs", false), Map.of("onFullLoad", "clear"));
        var original = new LinkedHashMap<>(candidate);
        original.put("settings", Map.of("readMode", "snapshot_only"));
        var created = controller.create(FLOW, original);
        var before = check(candidate);
        assertThat(before).containsEntry("findings", List.of());
        original.put("settings", Map.of("readMode", "cdc_only"));
        controller.replace(FLOW, created.getHeaders().getETag(), original);
        var after = controller.preview(FLOW, Map.of("revision", 2, "candidate", candidate, "configurationCheck", true));
        assertThat(onlyFinding(after)).containsEntry("code", "TS0350018");
        assertThat(after).containsKey(FINGERPRINT).doesNotContainEntry(FINGERPRINT, before.get(FINGERPRINT));
    }

    @Test
    void rejectsSourceOnlyConnectorsAsWriteTargetsBeforePublication() {
        artifacts.seed("""
                version: tapstate/v1
                kind: source
                id: warehouse
                connector: aws-rds-mysql
                """);
        var candidate = wizard(List.of(), Map.of("sourceId", "warehouse", "table", "lines"));
        controller.create(FLOW, candidate);
        var error = catchThrowableOfType(TapstateException.class, () -> check(candidate));
        assertThat(error).isNotNull();
        assertThat(error.code().code()).isEqualTo("TS0010026");
        assertThat(artifacts.get(FLOW)).isEmpty();
    }

    @Test
    void wizardBranchConflictsDisplayTheAuthoredStepName() {
        var candidate = wizard(List.of(), Map.of("sourceId", "warehouse", "table", "lines", "writeMode", "append"));
        var payload = (Map<String, Object>) candidate.get("wizard");
        var expand = Map.of("id", "expand", "type", "unwind", "fields",
                Map.of("path", "items", "include_array_index", "ordinal", "element_type", "string"));
        payload.put("root", Map.of("id", "orders-input", "sourceId", "shop", "table", "orders",
                "key", List.of("id"), "preTransforms", List.of(expand)));
        controller.create(FLOW, candidate);
        var finding = onlyFinding(check(candidate));
        assertThat(finding).containsEntry("code", "TS0010025");
        assertThat(subject(finding)).containsEntry("nodeId", "expand").containsEntry("step", "expand");
        assertThat((String) finding.get("message")).contains("expand").doesNotContain("__pre");
    }

    @Test
    void publishingAnInvalidAggregateReturnsTheCodedClientError() {
        controller.create(FLOW, draft(aggregateNode(), Map.of(), Map.of()));
        assertAggregateRefusal("TS0500012");
    }

    private void assertAggregateRefusal(String code) {
        var error = catchThrowableOfType(TapstateException.class, () -> controller.publish(FLOW,
                Map.of("revision", 1), new org.springframework.mock.web.MockHttpServletRequest()));
        var response = new ApiExceptionHandler(MessageCatalog.bundled()).handle(error);
        assertThat(response.getBody().code()).isEqualTo(code);
        assertThat(response.getStatusCode().value()).isEqualTo(400);
        assertThat(artifacts.get(FLOW)).isEmpty();
    }

    @Test
    void staleCandidatesCannotPreviewSettingsFromANewerRevision() {
        var candidate = wizard(List.of(), Map.of("sourceId", "warehouse", "table", "lines"));
        var created = controller.create(FLOW, candidate);
        var updated = new LinkedHashMap<>(candidate);
        updated.put("settings", Map.of("readMode", "snapshot_only"));
        controller.replace(FLOW, created.getHeaders().getETag(), updated);
        for (boolean checking : List.of(true, false)) {
            var request = Map.<String, Object>of("revision", 1, "candidate", candidate, "configurationCheck", checking);
            var failure = catchThrowableOfType(TapstateException.class, () -> controller.preview(FLOW, request));
            assertThat(failure).as("configurationCheck=%s", checking).isNotNull();
            assertThat(failure.code()).isEqualTo(PipelineDraftError.REVISION_CONFLICT);
        }
        assertThat(controller.preview(FLOW, Map.of("revision", 2, "candidate", candidate)))
                .containsEntry("revision", 2L).extracting("dsl").asString().contains("snapshot_only");
    }

    @Test
    void emptySettingsKeepTheLegacyWizardModeButDropSavedStartPoints() {
        var candidate = new LinkedHashMap<>(wizard(List.of(), Map.of("sourceId", "warehouse", "table", "lines")));
        var original = new LinkedHashMap<>(candidate);
        String start = "2026-12-14T08:00:00+08:00";
        original.put("settings", Map.of("readMode", "cdc_only", "sourceStartFrom", Map.of("shop", start)));
        controller.create(FLOW, original);
        ((Map<String, Object>) candidate.get("wizard")).put("readMode", "snapshot_only");
        candidate.put("settings", null);
        assertThat(previewDsl(candidate)).contains("snapshot_only").doesNotContain(start);
        candidate.put("settings", Map.of());
        assertThat(previewDsl(candidate)).contains("snapshot_only").doesNotContain(start);
        candidate.put("settings", Map.of("readMode", "cdc_only"));
        assertThat(previewDsl(candidate)).contains("cdc_only").doesNotContain(start);
    }

    @Test
    void rejectsInvalidSourceOverridesBeforeReportingAnUnwindConflict() {
        var unwind = Map.of("id", "expand", "type", "unwind",
                "config", Map.of("path", "items", "include_array_index", "ordinal", "element_type", "string"));
        var candidate = draft(unwind, Map.of(), Map.of("writeMode", "append"));
        controller.create(FLOW, candidate);
        var before = drafts.get(FLOW).orElseThrow();
        var graph = new LinkedHashMap<>((Map<String, Object>) candidate.get("graph"));
        var edited = new LinkedHashMap<>(candidate);
        edited.put("graph", graph);
        for (String field : List.of("callbackToken", "unknownOverride")) {
            graph.put("sourceNodeConfigs", Map.of("input", Map.of(field, "sensitive-value")));
            var failure = catchThrowableOfType(TapstateException.class, () -> check(edited));
            assertThat(failure).isNotNull();
            assertThat(failure.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
            assertThat(ApiExceptionHandler.statusFor(failure.code()).value()).isEqualTo(400);
            assertThat(failure.args().toString()).doesNotContain("sensitive-value");
        }
        graph.put("sourceNodeConfigs", Map.of("input", Map.of("preImage", false)));
        assertThat(onlyFinding(check(edited))).containsEntry("code", "TS0010025");
        assertThat(drafts.get(FLOW)).contains(before);
    }

    @Test
    void identifiesTheViewNodeWhenItsOutputIdDiffersFromItsEditorId() {
        var input = Map.of("id", "input", "type", "source", "sourceId", "shop", "table", "orders");
        var view = Map.of("id", "view-node", "type", "view", "metadata", Map.of("viewId", "view_out"),
                "config", Map.of("primaryKey", "region"));
        var draft = Map.<String, Object>of("pipelineId", FLOW, "mode", "dag", "graph", Map.of(
                "nodes", List.of(input, aggregateNode(), view),
                "edges", List.of(Map.of("id", "a", "source", "input", "target", "totals"),
                        Map.of("id", "b", "source", "totals", "target", "view-node")),
                "viewport", Map.of("x", 0, "y", 0, "zoom", 1)));
        controller.create(FLOW, draft);
        var load = onlyFinding(check(draft));
        assertThat(load).containsEntry("code", "TS0500012");
        assertThat(subject(load)).containsEntry("target", "view_out").containsEntry("step", "by_region")
                .containsEntry("path", "on_full_load").containsEntry("nodeId", "view-node");
    }

    private String previewDsl(Map<String, Object> candidate) {
        return (String) controller.preview(FLOW, Map.of("revision", 1, "candidate", candidate)).get("dsl");
    }

    private static Map<String, Object> aggregateNode() {
        return Map.of("id", "totals", "type", "aggregate", "metadata", Map.of("stepId", "by_region"),
                "config", totals().get("fields"));
    }

    @Test
    void checksSavedAndTransientWizardInputsBeforeADestinationIsChosen() {
        var unfinished = wizard(List.of(), Map.of());
        controller.create(FLOW, unfinished);
        var saved = drafts.get(FLOW).orElseThrow();
        var report = controller.preview(FLOW, Map.of("revision", 1, "configurationCheck", true));
        assertThat(report).containsEntry("findings", List.of());
        assertThat((Map<String, String>) report.get("dependencyVersions")).containsOnlyKeys("shop");
        var partial = wizard(List.of(), Map.of("sourceId", "warehouse"));
        assertThat(controller.preview(FLOW, Map.of("revision", 1, "candidate", partial))).containsKey("dsl");
        assertThat(check(partial)).containsEntry("findings", List.of());
        ((Map<String, Object>) partial.get("wizard")).put("sourceNodeConfigs",
                Map.of("orders-input", Map.of("preImage", false)));
        assertThat(check(partial)).containsEntry("findings", List.of());
        assertThat(previewDsl(partial)).contains("shop").doesNotContain("assistant_validation_");
        assertThat(drafts.get(FLOW)).contains(saved);
        assertThat(artifacts.get(FLOW)).isEmpty();
    }

    @Test
    void reportsUnsafeAggregateAsAnInvalidDraftJustLikePreview() {
        var filter = Map.of("id", "active", "type", "filter", "fields", Map.of("expr", "after.active == true"));
        var invalid = wizard(List.of(filter, totals()), Map.of("sourceId", "warehouse", "table", "totals",
                "writeMode", "upsert", "onFullLoad", "clear"));
        controller.create(FLOW, invalid);
        assertAggregateRefusal("TS0500002");
        for (boolean checking : List.of(false, true)) {
            var failure = catchThrowableOfType(TapstateException.class, () -> controller.preview(FLOW,
                    Map.of("revision", 1, "candidate", invalid, "configurationCheck", checking)));
            assertThat(ApiExceptionHandler.statusFor(failure.code()).value()).isEqualTo(400);
            assertThat(failure.code()).isEqualTo(PipelineDraftError.INVALID);
            assertThat(failure.args().get("reason").toString()).contains("TS0500002");
            assertThat(failure.getCause()).isInstanceOf(TapstateException.class);
        }
    }

    @Test
    void locatesWizardTransformAndSourceConflictsAtTheirAuthoredIds() {
        artifacts.seed("""
                version: tapstate/v1
                kind: source
                id: shop
                connector: mysql
                mode: cdc
                tables: [orders]
                srs: { enabled: false }
                """);
        var draft = wizard(List.of(totals()), Map.of("sourceId", "warehouse", "table", "totals"));
        controller.create(FLOW, draft);
        var load = onlyFinding(check(draft));
        assertThat(load).containsEntry("code", "TS0500012");
        assertThat(subject(load)).containsEntry("nodeId", "by_region");
        var input = onlyFinding(check(wizard(List.of(totals()), Map.of())));
        assertThat(subject(input)).containsEntry("source", "shop").containsEntry("nodeId", "orders-input");
    }

    @Test
    void rejectsAnExplicitNullCandidateInBothPreviewModes() {
        controller.create(FLOW, wizard(List.of(), Map.of("sourceId", "warehouse", "table", "lines")));
        var request = new LinkedHashMap<String, Object>();
        request.put("revision", 1);
        request.put("candidate", null);
        for (boolean checking : List.of(false, true)) {
            request.put("configurationCheck", checking);
            var error = catchThrowableOfType(TapstateException.class, () -> controller.preview(FLOW, request));
            assertThat(error).isNotNull();
            assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
            assertThat(error.args()).containsEntry("reason", "candidate must be a draft object");
        }
    }

    @Test
    void refusesUnverifiedSourceSettingsOnATransientCandidate() {
        var original = wizard(List.of(), Map.of("sourceId", "warehouse", "table", "lines"));
        controller.create(FLOW, original);
        var payload = new LinkedHashMap<>((Map<String, Object>) original.get("wizard"));
        var candidate = Map.<String, Object>of("pipelineId", FLOW, "mode", "wizard", "wizard", payload);
        for (String field : List.of("unknownOverride", "callbackToken")) {
            payload.put("sourceNodeConfigs", Map.of("orders-input", Map.of(field, "private-value")));
            var failure = catchThrowableOfType(TapstateException.class, () -> check(candidate));
            assertThat(failure).isNotNull();
            assertThat(failure.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
            assertThat(failure.args().toString()).doesNotContain("private-value");
        }
        payload.put("sourceNodeConfigs", Map.of("orders-input", Map.of("preImage", false)));
        assertThat(check(candidate)).containsEntry("findings", List.of());
        assertThat(check(original)).containsEntry("findings", List.of());
    }

    private Map<String, Object> check(Map<String, Object> candidate) {
        return controller.preview(FLOW, Map.of("revision", 1, "configurationCheck", true, "candidate", candidate));
    }

    private static Map<String, Object> wizard(List<?> transforms, Map<String, String> destination) {
        var payload = new LinkedHashMap<String, Object>();
        payload.put("root", Map.of("id", "orders-input", "sourceId", "shop", "table", "orders",
                "key", List.of("id"), "preTransforms", List.of()));
        payload.put("related", List.of());
        payload.put("transforms", transforms);
        if (!destination.isEmpty()) payload.put("output", Map.of("kind", "source", "config", destination));
        return Map.of("pipelineId", FLOW, "mode", "wizard", "wizard", payload);
    }

    private static Map<String, Object> totals() {
        return Map.of("id", "by_region", "type", "aggregate", "fields", Map.of("key", List.of("id"),
                "groupBy", Map.of("region", "$region"), "fields", Map.of("orders_count", Map.of("count", true))));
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
