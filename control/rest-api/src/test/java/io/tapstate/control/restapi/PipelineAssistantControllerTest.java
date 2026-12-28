package io.tapstate.control.restapi;

import io.tapstate.control.core.PipelineDraftError;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.control.core.AiProviderClient;
import io.tapstate.control.core.AiProviderService;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.AuthenticationMode;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.CredentialAuthentication;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.TapstatePrincipal;
import io.tapstate.control.core.VerifiedToken;
import io.tapstate.control.core.SourceProjectionService;
import io.tapstate.control.core.SourceRepresentation;
import io.tapstate.control.core.ApplyService;
import io.tapstate.control.core.PlanAdvisories;
import io.tapstate.control.core.SchemaDerivation;
import io.tapstate.control.core.OpenAiCompatibleClient;
import io.tapstate.core.catalog.TapstateCatalog;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.Resource;
import io.tapstate.spi.store.AiProviderSettingsStore;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.control.core.AiProviderSettings;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.SchemaStore;
import io.tapstate.spi.store.AuditStore;
import jakarta.servlet.http.HttpServletRequest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.security.core.context.SecurityContextHolder;
import tools.jackson.databind.json.JsonMapper;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import static org.assertj.core.api.Assertions.*;

class PipelineAssistantControllerTest {
    @Test void keylessInputCanAppendButCannotInventAnUpsertKey() {
        var context = Map.<String,Object>of("sources", List.of(Map.of("sourceId", "src", "tables", List.of(
                Map.of("name", "events", "primaryKey", List.of(), "fields", List.of(Map.of("name", "type", "type", "text")))))));
        var root = new PipelineDraft.Root("root", "src", "events", List.of(), List.of());
        var append = new PipelineDraft.Output("source", Map.of("writeMode", "append"));
        var upsert = new PipelineDraft.Output("source", Map.of("writeMode", "upsert"));
        var invented = new PipelineDraft.Root("root", "src", "events", List.of("type"), List.of());
        assertThat(AssistantModelEvidence.supports(new PipelineDraft.Wizard(root, List.of(), List.of(), append), context)).isTrue();
        assertThat(AssistantModelEvidence.supports(new PipelineDraft.Wizard(root, List.of(), List.of(), upsert), context)).isFalse();
        assertThat(AssistantModelEvidence.supports(new PipelineDraft.Wizard(invented, List.of(), List.of(), append), context)).isFalse();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource(delimiter = '|', value = {
            "customer | {'name': after.customer.name} | false",
            "customer | has(after.customer) ? {'name': after.customer.name} : dyn(null) | true",
            "customerName | after.customer.name | false",
            "customerName | after.id > 0 ? after.customer.name : '' | false",
            "customerName | has(after.customer) ? '' : after.customer.name | false",
            "customerName | after.customer['name'] | false",
            "customerName | has(after.customer) ? after.customer.name : '' | true"
    })
    void validatedProposalRequiresAGuardForAnOptionalChildProjection(
            String target, String expression, boolean valid) throws Exception {
        var rule = Map.of("outputField", target, "ruleType", "compute", "value", "=" + expression);
        var change = Map.<String, Object>of("id", "project", "type", "map", "enabled", true,
                "config", Map.of("map", Map.of("passthroughUnlisted", true, "fields", List.of(rule))));
        var result = validateOrderChange("snapshot_and_cdc", List.of(), change);
        assertThat(result).containsEntry("valid", valid);
        if (!valid) {
            assertThat(result).doesNotContainKey("candidateWizard");
            var diagnostics = AssistantWizardJson.list(AssistantWizardJson.object(result.get("validation")).get("diagnostics"));
            assertThat(AssistantWizardJson.object(diagnostics.getFirst()))
                    .containsEntry("code", ControlError.AI_INVALID_PROPOSAL.code());
        } else if (target.equals("customer")) {
            var paths = AssistantWizardJson.list(result.get("outputFields")).stream()
                    .map(row -> AssistantWizardJson.object(row).get("path")).toList();
            assertThat(paths).contains("items", "customer");
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource(delimiter = '|', value = {
            "snapshot_only | has(after.customer) | true",
            "snapshot_only | op == 'r' && has(after.customer) | true",
            "snapshot_and_cdc | op == 'i' && has(after.customer) | true",
            "snapshot_and_cdc | has(after.customer) | false",
            "snapshot_only | has(after.customer) == false | false"
    })
    void existingSnapshotFilterProtectsCustomerProjectionDuringRefinement(
            String mode, String predicate, boolean valid) throws Exception {
        var saved = List.of(
                Map.of("id", "matched", "type", "filter", "fields", Map.of("expr", predicate)),
                Map.of("id", "project", "type", "map", "fields", Map.of("customerName", "=after.customer.name")));
        var change = Map.<String, Object>of("id", "positive", "type", "filter", "enabled", true,
                "config", Map.of("filter", Map.of("expr", "after.id > 0")));
        var result = validateOrderChange(mode, saved, change);
        assertThat(result).containsEntry("valid", valid);
        if (!valid) {
            assertThat(result).doesNotContainKey("candidateWizard");
            return;
        }
        var candidate = AssistantWizardJson.object(result.get("candidateWizard"));
        var steps = AssistantWizardJson.writeTransforms(candidate.get("transforms"));
        assertThat(steps).hasSize(3);
        assertThat(steps.subList(0, 2)).isEqualTo(saved);
    }

    @Test void validatedProjectionChainMustGuardMaterializedNulls() throws Exception {
        var saved = List.of(Map.of("id", "project", "type", "map", "fields", Map.of("customer",
                "=has(after.customer) ? {'name': after.customer.name} : dyn(null)")));
        for (String expression : List.of("after.customer.name", "has(after.customer) ? after.customer.name : ''",
                "has(after.customer) && after.customer != null ? after.customer.name : ''")) {
            var rule = Map.of("outputField", "customerName", "ruleType", "compute", "value", "=" + expression);
            var change = Map.<String,Object>of("id", "next", "type", "map", "enabled", true,
                    "config", Map.of("map", Map.of("passthroughUnlisted", true, "fields", List.of(rule))));
            var result = validateOrderChange("snapshot_and_cdc", saved, change);
            boolean valid = expression.contains("!= null");
            assertThat(result).as(expression).containsEntry("valid", valid);
            if (!valid) {
                assertThat(result).doesNotContainKey("candidateWizard");
                var diagnostics = AssistantWizardJson.list(AssistantWizardJson.object(result.get("validation")).get("diagnostics"));
                assertThat(AssistantWizardJson.object(diagnostics.getFirst()))
                        .containsEntry("code", ControlError.AI_INVALID_PROPOSAL.code());
            }
        }
    }

    @Test void validatedAliasedProjectionMustGuardMaterializedNulls() throws Exception {
        var saved = List.of(Map.of("id", "project", "type", "map", "fields", Map.of("client",
                "=has(after.customer) ? {'name': after.customer.name} : dyn(null)")));
        for (String expression : List.of("after.client.name", "has(after.client) ? after.client.name : ''",
                "after.client != null ? after.client.name : ''")) {
            var rule = Map.of("outputField", "customerName", "ruleType", "compute", "value", "=" + expression);
            var change = Map.<String,Object>of("id", "next", "type", "map", "enabled", true,
                    "config", Map.of("map", Map.of("passthroughUnlisted", true, "fields", List.of(rule))));
            var result = validateOrderChange("snapshot_and_cdc", saved, change);
            boolean valid = expression.contains("!= null");
            assertThat(result).as(expression).containsEntry("valid", valid);
            if (!valid) {
                assertThat(result).doesNotContainKey("candidateWizard");
                var diagnostics = AssistantWizardJson.list(AssistantWizardJson.object(result.get("validation")).get("diagnostics"));
                assertThat(AssistantWizardJson.object(diagnostics.getFirst()))
                        .containsEntry("code", ControlError.AI_INVALID_PROPOSAL.code());
            }
        }
    }

    private Map<String, Object> validateOrderChange(
            String readMode, List<?> saved, Map<String, Object> change) throws Exception {
        var mapper = JsonMapper.builder().build();
        var fixture = AssistantWizardJson.object(mapper.readValue(getClass().getResourceAsStream("/builder-reviewed-draft.json")
                .readAllBytes(), Map.class));
        var draft = AssistantWizardJson.object(fixture.get("draft"));
        draft.put("settings", Map.of("readMode", readMode));
        AssistantWizardJson.object(draft.get("wizard")).put("transforms", saved);
        var base = PipelineDraftJson.read(mapper, draft, "orders-sync", 1, "author");
        var service = org.mockito.Mockito.mock(PipelineDraftService.class);
        var compiler = new io.tapstate.control.core.PipelineDraftCompiler();
        org.mockito.Mockito.when(service.find("orders-sync")).thenReturn(Optional.of(base));
        org.mockito.Mockito.when(service.preview("orders-sync", 1)).thenReturn(compiler.compile(base));
        org.mockito.Mockito.when(service.previewCandidate(org.mockito.ArgumentMatchers.eq("orders-sync"),
                org.mockito.ArgumentMatchers.any(PipelineDraft.class))).thenAnswer(call -> compiler.compile(call.getArgument(1)));
        var candidate = AssistantWizardJson.view(AssistantWizardJson.object(draft.get("wizard")));
        var fields = List.of("id", "customer_id", "order_id", "name").stream()
                .map(name -> Map.of("name", name, "type", "int")).toList();
        var tables = List.of("orders", "customers", "order_items").stream()
                .map(name -> Map.of("name", name, "primaryKey", List.of("id"), "fields", fields)).toList();
        Map<String,Object> context = Map.of("proposalEnabled", true,
                "sources", List.of(Map.of("sourceId", "orders_mysql", "tables", tables)));
        var assistant = controller(service);
        var transforms = new java.util.ArrayList<>(AssistantWizardJson.list(candidate.get("transforms")));
        transforms.add(change);
        candidate.put("transforms", transforms);
        return assistant.validateAuthorized(base, candidate, context, java.util.Locale.ENGLISH);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void ambiguousUnionRequiresASelectedOrPersistedSourceBeforeReview(boolean beforeJoin) {
        var base = draft();
        var service = org.mockito.Mockito.mock(PipelineDraftService.class);
        var compiler = new io.tapstate.control.core.PipelineDraftCompiler();
        org.mockito.Mockito.when(service.find("orders")).thenReturn(Optional.of(base));
        org.mockito.Mockito.when(service.preview("orders", 1)).thenReturn(compiler.compile(base));
        org.mockito.Mockito.when(service.previewCandidate(org.mockito.ArgumentMatchers.eq("orders"),
                org.mockito.ArgumentMatchers.any(PipelineDraft.class))).thenAnswer(call -> compiler.compile(call.getArgument(1)));
        var mapper = JsonMapper.builder().build();
        var original = AssistantWizardJson.object(PipelineDraftJson.write(mapper, base).get("wizard"));
        var candidate = AssistantWizardJson.view(original);
        var owner = beforeJoin
                ? new java.util.LinkedHashMap<>(AssistantWizardJson.object(candidate.get("root"))) : candidate;
        if (beforeJoin) candidate.put("root", owner);
        owner.put("transforms", List.of(Map.of("id", "merge", "type", "union", "enabled", true,
                "config", Map.of("union", Map.of("from", List.of("east.archive"))))));
        var fields = List.of(Map.of("name", "id", "type", "int"));
        var orders = Map.of("name", "orders", "primaryKey", List.of("id"), "fields", fields);
        var archive = Map.of("name", "archive", "primaryKey", List.of("id"), "fields", fields);
        var context = new java.util.LinkedHashMap<String,Object>();
        context.put("proposalEnabled", true);
        context.put("sources", List.of(Map.of("sourceId", "src", "tables", List.of(orders)),
                Map.of("sourceId", "east", "tables", List.of(archive)),
                Map.of("sourceId", "west", "tables", List.of(archive))));
        var east = Map.of("sourceId", "east", "table", "archive");
        var west = Map.of("sourceId", "west", "table", "archive");
        var assistant = controller(service);
        var locale = java.util.Locale.ENGLISH;
        var result = assistant.validateAuthorized(base, candidate, context, locale);
        assertThat(result).containsEntry("valid", false).doesNotContainKey("candidateWizard");
        assertThat(AssistantWizardJson.object(result.get("clarification"))).containsEntry("choices", List.of(east, west));
        context.put("references", List.of(west));
        assertThat(assistant.validateAuthorized(base, candidate, context, locale)).containsKey("clarification");
        context.put("references", List.of(east));
        // Selecting a Source resolves the ambiguity, but a Union before a join still
        // cannot prove an upsert key. The independent key check must remain in force.
        assertThat(assistant.validateAuthorized(base, candidate, context, locale))
                .doesNotContainKey("clarification").containsEntry("valid", !beforeJoin);
        var body = new java.util.LinkedHashMap<>(PipelineDraftJson.write(mapper, base));
        body.put("wizard", AssistantWizardJson.wire(candidate, original));
        var saved = PipelineDraftJson.read(mapper, body, "orders", 1, "author");
        context.remove("references");
        context.put("currentWizard", candidate);
        org.mockito.Mockito.when(service.find("orders")).thenReturn(Optional.of(saved));
        org.mockito.Mockito.when(service.preview("orders", 1)).thenReturn(compiler.compile(saved));
        assertThat(assistant.validateAuthorized(saved, candidate, context, locale))
                .doesNotContainKey("clarification").containsEntry("valid", !beforeJoin);
    }

    @Test void durableValidatedCandidateExposesOnlyTheAuthoritativeModelQueryIdentity() {
        var base = draft();
        var service = org.mockito.Mockito.mock(PipelineDraftService.class);
        org.mockito.Mockito.when(service.find("orders")).thenReturn(Optional.of(base));
        var compiled = new io.tapstate.control.core.PipelineDraftCompiler().compile(base);
        org.mockito.Mockito.when(service.preview("orders", 1)).thenReturn(compiled);
        org.mockito.Mockito.when(service.previewCandidate(org.mockito.ArgumentMatchers.eq("orders"),
                org.mockito.ArgumentMatchers.any(PipelineDraft.class))).thenReturn(compiled);
        var mapper = JsonMapper.builder().build();
        var candidate = AssistantWizardJson.view(AssistantWizardJson.object(PipelineDraftJson.write(mapper, base).get("wizard")));
        var context = new java.util.LinkedHashMap<String, Object>();
        context.put("proposalEnabled", true);
        context.put("sources", List.of(Map.of("sourceId", "src", "tables", List.of(
                Map.of("name", "orders", "primaryKey", List.of("id"),
                        "fields", List.of(Map.of("name", "id", "type", "int")))))));
        var result = controller(service).validateAuthorized(base, candidate, context, java.util.Locale.ENGLISH);
        assertThat(result).containsEntry("valid", true).containsEntry("comparisonBase", "draft")
                .containsEntry("modelQuery", Map.of("revision", 1L, "nodeIds", List.of("dst_orders")))
                .doesNotContainKeys("outputShape", "modelShape");
        context.put("workingWizard", candidate);
        assertThat(controller(service).validateAuthorized(base, candidate, context, java.util.Locale.ENGLISH))
                .containsEntry("comparisonBase", "proposal");
    }

    @Test void durableMapDeletionDoesNotAuthorizeCredentialsInOtherRulesOrNestedValues() {
        var base = draft();
        var service = org.mockito.Mockito.mock(PipelineDraftService.class);
        org.mockito.Mockito.when(service.find("orders")).thenReturn(Optional.of(base));
        var compiler = new io.tapstate.control.core.PipelineDraftCompiler();
        org.mockito.Mockito.when(service.preview("orders", 1)).thenReturn(compiler.compile(base));
        org.mockito.Mockito.when(service.previewCandidate(org.mockito.ArgumentMatchers.eq("orders"),
                org.mockito.ArgumentMatchers.any(PipelineDraft.class)))
                .thenAnswer(call -> compiler.compile(call.getArgument(1, PipelineDraft.class)));
        var mapper = JsonMapper.builder().build();
        var candidate = AssistantWizardJson.view(AssistantWizardJson.object(PipelineDraftJson.write(mapper, base).get("wizard")));
        Map<String,Object> context = Map.of("proposalEnabled", true, "sources", List.of(Map.of("sourceId", "src",
                "tables", List.of(Map.of("name", "orders", "primaryKey", List.of("id"), "fields", List.of(
                        Map.of("name", "id", "type", "int"), Map.of("name", "refresh_token", "type", "string")))))));
        var assistant = controller(service);
        var drop = Map.of("outputField", "refresh_token", "ruleType", "delete");
        var rules = new java.util.ArrayList<Map<String,String>>();
        rules.add(drop);
        candidate.put("transforms", List.of(Map.of("id", "redact", "type", "map", "enabled", true,
                "config", Map.of("map", Map.of("passthroughUnlisted", true, "fields", rules)))));
        assertThat(assistant.validateAuthorized(base, candidate, context, java.util.Locale.ENGLISH)).containsEntry("valid", true);
        for (var unsafe : List.of(
                Map.of("outputField", "client_secret", "ruleType", "literal", "value", "\"example\""),
                Map.of("outputField", "info", "ruleType", "literal", "value", "{\"client_secret\":\"example\"}"),
                Map.of("outputField", "description", "ruleType", "literal", "value", "\"client_secret=example\""))) {
            rules.add(unsafe);
            var rejected = assistant.validateAuthorized(base, candidate, context, java.util.Locale.ENGLISH);
            assertThat(rejected).containsEntry("valid", false).doesNotContainKey("candidateWizard");
            assertThat(rejected.toString()).doesNotContain("example");
            rules.removeLast();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false, false", "true, false", "false, true", "true, true"})
    void durableDestinationEditPreservesAnAuthoredFallbackWithoutAuthorizingNewOnes(
            boolean childFilter, boolean nestedFallback) throws Exception {
        var mapper = JsonMapper.builder().build();
        var fixture = AssistantWizardJson.object(mapper.readValue(getClass().getResourceAsStream("/builder-reviewed-draft.json")
                .readAllBytes(), Map.class));
        var draft = AssistantWizardJson.object(fixture.get("draft"));
        draft.put("pipelineId", "orders");
        var wizard = AssistantWizardJson.object(draft.get("wizard"));
        var customer = AssistantWizardJson.object(AssistantWizardJson.list(wizard.get("related")).getFirst());
        var relation = AssistantWizardJson.object(customer.get("relation"));
        relation.put("orOn", List.of(Map.of("id", "id")));
        if (nestedFallback) {
            var items = AssistantWizardJson.object(AssistantWizardJson.list(wizard.get("related")).get(1));
            items.put("parentId", "customer");
            AssistantWizardJson.object(items.get("relation")).put("orOn", List.of(Map.of("id", "id")));
        }
        var base = PipelineDraftJson.read(mapper, draft, "orders", 1, "author");
        var service = org.mockito.Mockito.mock(PipelineDraftService.class);
        org.mockito.Mockito.when(service.find("orders")).thenReturn(Optional.of(base));
        var compiled = new io.tapstate.control.core.PipelineDraftCompiler().compile(base);
        org.mockito.Mockito.when(service.preview("orders", 1)).thenReturn(compiled);
        org.mockito.Mockito.when(service.previewCandidate(org.mockito.ArgumentMatchers.eq("orders"),
                org.mockito.ArgumentMatchers.any(PipelineDraft.class))).thenReturn(compiled);
        var candidate = AssistantWizardJson.view(wizard);
        candidate.put("destinationTable", "archived_orders");
        var customerView = AssistantWizardJson.object(AssistantWizardJson.list(candidate.get("relations")).getFirst());
        if (childFilter) {
            customerView.put("transforms", List.of(Map.of("id", "positive-customers", "type", "filter", "enabled", true,
                    "config", Map.of("filter", Map.of("expr", "after.id > 0")))));
        }
        var fields = List.of(Map.of("name", "id", "type", "int"), Map.of("name", "customer_id", "type", "int"),
                Map.of("name", "order_id", "type", "int"));
        var tables = List.of("orders", "customers", "order_items").stream()
                .map(name -> Map.of("name", name, "primaryKey", List.of("id"), "fields", fields)).toList();
        Map<String,Object> context = Map.of("proposalEnabled", true,
                "sources", List.of(Map.of("sourceId", "orders_mysql", "tables", tables)));
        assertThat(controller(service).validateAuthorized(base, candidate, context, java.util.Locale.ENGLISH))
                .containsEntry("valid", true);
        assertThat(AssistantModelEvidence.supports(base.wizard(), context)).isFalse();

        customerView.put("conditions", List.of(Map.of("childKey", "id", "parentKey", "order_id")));
        assertThat(controller(service).validateAuthorized(base, candidate, context, java.util.Locale.ENGLISH))
                .as("an existing fallback does not authorize a changed primary join")
                .containsEntry("valid", false).doesNotContainKey("candidateWizard");
        customerView.put("conditions", List.of(Map.of("childKey", "id", "parentKey", "customer_id")));
        customerView.put("transforms", List.of(Map.of("id", "replace-customer-key", "type", "map", "enabled", true,
                "config", Map.of("map", Map.of("passthroughUnlisted", true, "fields", List.of(
                        Map.of("outputField", "id", "ruleType", "literal", "value", "1")))))));
        assertThat(controller(service).validateAuthorized(base, candidate, context, java.util.Locale.ENGLISH))
                .as("an existing fallback does not authorize overwritten join-key provenance")
                .containsEntry("valid", false).doesNotContainKey("candidateWizard");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = PipelineDraft.Shape.class, names = {"ARRAY", "OBJECT"})
    void durableDestinationEditAcceptsReorderedJoinKeysAndExtraEqualityPredicates(PipelineDraft.Shape shape) {
        var root = new PipelineDraft.Root("root", "src", "orders", List.of("id", "region"), List.of());
        var on = shape.holdsRows()
                ? List.of(new PipelineDraft.FieldPair("order_region", "region"),
                        new PipelineDraft.FieldPair("order_id", "id"), new PipelineDraft.FieldPair("tenant", "tenant"))
                : List.of(new PipelineDraft.FieldPair("region", "customer_region"),
                        new PipelineDraft.FieldPair("id", "customer_id"), new PipelineDraft.FieldPair("tenant", "tenant"));
        var relation = new PipelineDraft.Relation(on, shape, "customers", List.of("id", "region"), List.of());
        var related = new PipelineDraft.Related("customers", "root", "src", "customers", relation, List.of());
        var wizard = new PipelineDraft.Wizard(root, List.of(related), List.of(),
                new PipelineDraft.Output("atlas", Map.of("sourceId", "target", "table", "orders", "writeMode", "upsert")));
        var original = draft();
        var base = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.WIZARD, "Orders", null, null,
                wizard, null, null, null, original.createdAt(), original.updatedAt(), "author");
        var fields = List.of("id", "region", "tenant", "order_id", "order_region", "customer_id", "customer_region")
                .stream().map(name -> Map.of("name", name, "type", "int")).toList();
        var tables = List.of("orders", "customers").stream().map(name -> Map.of("name", name,
                "primaryKey", List.of("id", "region"), "fields", fields)).toList();
        Map<String, Object> context = Map.of("proposalEnabled", true,
                "sources", List.of(Map.of("sourceId", "src", "tables", tables)));
        var service = org.mockito.Mockito.mock(PipelineDraftService.class);
        org.mockito.Mockito.when(service.find("orders")).thenReturn(Optional.of(base));
        var compiled = new io.tapstate.control.core.PipelineDraftCompiler().compile(base);
        org.mockito.Mockito.when(service.preview("orders", 1)).thenReturn(compiled);
        org.mockito.Mockito.when(service.previewCandidate(org.mockito.ArgumentMatchers.eq("orders"),
                org.mockito.ArgumentMatchers.any(PipelineDraft.class))).thenReturn(compiled);
        var mapper = JsonMapper.builder().build();
        var candidate = AssistantWizardJson.view(AssistantWizardJson.object(PipelineDraftJson.write(mapper, base).get("wizard")));
        candidate.put("destinationTable", "archived_orders");
        assertThat(controller(service).validateAuthorized(base, candidate, context, java.util.Locale.ENGLISH))
                .containsEntry("valid", true);

        var incomplete = new PipelineDraft.Relation(on.subList(1, on.size()), shape, "customers",
                List.of("id", "region"), List.of());
        assertThat(AssistantModelEvidence.supports(new PipelineDraft.Wizard(root,
                List.of(new PipelineDraft.Related("customers", "root", "src", "customers", incomplete, List.of())),
                List.of(), wizard.output()), context, wizard)).isFalse();
        var changed = new PipelineDraft.Related("customers", "root", "src", "customers", relation,
                List.of(new PipelineDraft.Transform("replace-tenant", "map", Map.of("tenant", "=1"))));
        assertThat(AssistantModelEvidence.supports(new PipelineDraft.Wizard(root, List.of(changed), List.of(),
                wizard.output()), context, wizard)).isFalse();
    }

    @Test void inheritedAssemblyKeyCannotBeRedirectedToAnotherColumnWithTheSameType() {
        var root = new PipelineDraft.Root("root", "src", "orders", List.of("id"), List.of());
        var relation = new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("order_id", "id")),
                PipelineDraft.Shape.ARRAY, "items", List.of("id"), List.of("item_key"));
        var source = new PipelineDraft.Output("atlas",
                Map.of("sourceId", "target", "table", "orders", "writeMode", "upsert"));
        java.util.function.Function<String, PipelineDraft.Wizard> model = column -> {
            var alias = new PipelineDraft.Transform("alias", "map", Map.of("item_key", "$" + column));
            var items = new PipelineDraft.Related("items", "root", "src", "items", relation, List.of(alias));
            return new PipelineDraft.Wizard(root, List.of(items), List.of(), source);
        };
        var fields = List.of("id", "order_id", "line_number", "quantity").stream()
                .map(name -> Map.of("name", name, "type", "int")).toList();
        var tables = List.of("orders", "items").stream()
                .map(name -> Map.of("name", name, "primaryKey", List.of("id"), "fields", fields)).toList();
        Map<String,Object> context = Map.of("sources", List.of(Map.of("sourceId", "src", "tables", tables)));
        var saved = model.apply("line_number");
        assertThat(AssistantModelEvidence.supports(saved, context, saved)).isTrue();
        assertThat(AssistantModelEvidence.supports(model.apply("quantity"), context, saved))
                .as("lines 1 and 2 can both have quantity 1; the assembly key must still distinguish them").isFalse();
    }

    @Test void savedRootAndFortyAdditionalInputsExceedTheCombinedTableBudget() {
        var service = org.mockito.Mockito.mock(PipelineDraftService.class);
        var assistant = controller(service);
        var refs = java.util.stream.IntStream.range(0, 40)
                .mapToObj(i -> new io.tapstate.control.core.ConversationState.Reference("src", "table_" + i)).toList();
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                assistant.checkReferences(draft(), refs, Map.of()))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(ControlError.AI_CONTEXT_TOO_LARGE));
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                assistant.authorizedContext(draft(), List.of(), Map.of(), Map.of(), refs))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(ControlError.AI_CONTEXT_TOO_LARGE));
    }

    @Test void durableGenerationUsesTheBudgetedBoundaryAndNeverPersistsReasoning() {
        var beans = new DefaultListableBeanFactory();
        var assistant = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class), null,
                new OpenAiCompatibleClient(), JsonMapper.builder().build());
        var calls = new AtomicInteger();
        var guards = new AtomicInteger();
        AiProviderClient provider = new AiProviderClient() {
            public void check(AiProviderSettings settings) { throw new AssertionError("no connection probe"); }
            public Optional<Map<String, Object>> propose(AiProviderSettings settings, List<Map<String, String>> messages,
                    Map<String, Object> context, java.util.function.Consumer<String> output) {
                throw new AssertionError("durable generation must not use the legacy boundary");
            }
            public Optional<Map<String, Object>> proposeBudgeted(AiProviderSettings settings,
                    List<List<Map<String, String>>> history, String latest, Map<String, Object> context, Output output) {
                calls.incrementAndGet();
                assertThat(latest).isEqualTo("Explain the output");
                assertThat(history).hasSize(1);
                output.reasoning(new Reasoning("r", Reasoning.Phase.START, ""));
                output.reasoning(new Reasoning("r", Reasoning.Phase.DELTA, "HIDDEN_SENTINEL"));
                output.reasoning(new Reasoning("r", Reasoning.Phase.END, ""));
                output.accept("Visible answer");
                return Optional.empty();
            }
        };
        var events = java.util.Collections.synchronizedList(new java.util.ArrayList<Map<String, Object>>());
        var route = new AiProviderController.Route(new AiProviderSettings("openai-compatible", "https://api.openai.com/v1",
                "test", "sk-test"), provider);
        assistant.generateTurn(draft(), route, List.of(List.of(Map.of("role", "user", "content", "Previous"),
                Map.of("role", "assistant", "content", "Previous answer"))), "Explain the output", Map.of(),
                java.util.Locale.ENGLISH, guards::incrementAndGet, events::add);
        assertThat(calls).hasValue(1);
        assertThat(guards.get()).isGreaterThanOrEqualTo(3);
        assertThat(events.toString()).contains("Visible answer", "finish").doesNotContain("HIDDEN_SENTINEL", "reasoning");
    }

    @Test
    void assistantCandidatesKeepNodeSettingsOnTheSameInputAndHideThemFromProviderContext() {
        var config = Map.of("custom-root", Map.of("preImage", false), "child", Map.of("preImage", true));
        var wire = Map.<String, Object>of(
                "root", Map.of("id", "custom-root", "sourceId", "src", "table", "orders", "key", List.of("id")),
                "related", List.of(Map.of("id", "child", "parentId", "custom-root", "sourceId", "src", "table", "items")),
                "sourceNodeConfigs", config);

        var providerView = AssistantWizardJson.view(wire);
        assertThat(providerView).doesNotContainKey("sourceNodeConfigs");
        assertThat(AssistantWizardJson.list(providerView.get("relations"))).hasSize(1);
        providerView.put("destinationTable", "archived_orders");
        var candidate = AssistantWizardJson.wire(providerView, wire);
        assertThat(candidate).containsEntry("sourceNodeConfigs", config);
        assertThat(AssistantWizardJson.object(AssistantWizardJson.candidateView(candidate).get("root")))
                .containsEntry("nodeId", "custom-root");

        var root = new java.util.LinkedHashMap<>(AssistantWizardJson.object(providerView.get("root")));
        root.put("source", "replacement");
        providerView.put("root", root);
        providerView.put("sourceNodeConfigs", Map.of("custom-root", Map.of("preImage", true)));
        assertThat(AssistantWizardJson.wire(providerView, wire))
                .containsEntry("sourceNodeConfigs", Map.of("child", Map.of("preImage", true)));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void onPremStreamPublishesOnlyWhileTheOriginalAuthenticationIsActive(boolean retire) throws Exception {
        var drafts = new PipelineApiTest.FakePipelineDraftStore();
        var base = draft();
        drafts.create(base);
        var artifacts = new PipelineApiTest.FakeArtifactStore();
        artifacts.seed("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\nconfig: {}\n");
        artifacts.seed("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\nconfig: {}\n");
        var schema = new DiscoveredSourceModel("src", "mysql", 1,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders",
                        List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of()))));
        SchemaStore schemaStore = new SchemaStore() {
            public void save(DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
            public Optional<DiscoveredSourceModel> get(String id) {
                return "src".equals(id) ? Optional.of(schema) : Optional.empty();
            }
        };
        var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
        var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, schemaStore,
                PlanAdvisories.none(), SchemaDerivation.none());
        var mapper = JsonMapper.builder().build();
        var candidate = AssistantWizardJson.view(
                AssistantWizardJson.object(PipelineDraftJson.write(mapper, base).get("wizard")));
        candidate.put("destinationTable", "customer_orders");
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(drafts,
                new PipelineApiTest.TestApp().artifactQueryService(artifacts), audit, apply));
        beans.registerSingleton("schemas", new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore));
        beans.registerSingleton("mode", AuthenticationMode.ON_PREM);
        var providerService = org.mockito.Mockito.mock(AiProviderService.class);
        org.mockito.Mockito.when(providerService.require("[\"on-prem\"]"))
                .thenReturn(new AiProviderSettings("openai-compatible", "https://api.openai.com/v1", "model", "test-key"));
        beans.registerSingleton("providerService", providerService);

        var active = new AtomicBoolean(true);
        AiProviderClient client = new AiProviderClient() {
            public void check(AiProviderSettings settings) { }

            public Optional<Map<String, Object>> propose(AiProviderSettings settings, List<Map<String, String>> messages,
                    Map<String, Object> context, java.util.function.Consumer<String> text) {
                if (retire) active.set(false);
                text.accept("Provider output");
                return Optional.of(candidate);
            }
        };
        var providers = new AiProviderController(beans.getBeanProvider(AiProviderService.class), null,
                beans.getBeanProvider(AuthenticationMode.class), client);
        var assistant = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class), providers, client,
                mapper);
        var token = new VerifiedToken("operator", Scope.WRITE);
        var original = new CredentialAuthentication(token, Optional.empty(), Optional.empty(), () -> {
            if (!active.get()) throw AiProviderService.error(ControlError.UNAUTHENTICATED);
        });
        SecurityContextHolder.getContext().setAuthentication(new TapstateAuthentication(TapstatePrincipal.humanJwt(token), original));
        org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody stream;
        try {
            stream = assistant.assistant("orders", Map.of("revision", 1,
                    "messages", List.of(Map.of("role", "user", "text", "Suggest a pipeline"))),
                    new MockHttpServletRequest(), new MockHttpServletResponse()).getBody();
        } finally {
            SecurityContextHolder.clearContext();
        }
        var output = new ByteArrayOutputStream();
        stream.writeTo(output);
        String events = output.toString(StandardCharsets.UTF_8);
        if (retire) {
            assertThat(events).contains(ControlError.UNAUTHENTICATED.code(), "[DONE]")
                    .doesNotContain("Provider output", "data-proposal");
        } else {
            assertThat(events).contains("Provider output", "data-proposal", "customer_orders", "[DONE]");
        }
    }

    @Test void malformedMessageEntryIsRejectedWithCodedRequestErrorBeforeStreaming() {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        store.create(draft());
        var providers = providerController();
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(store));
        var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class), providers,
                new OpenAiCompatibleClient(),
                JsonMapper.builder().build());
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/pipelines/orders/draft:assistant");

        assertThatThrownBy(() -> controller.assistant("orders",
                Map.of("revision", 1, "messages", List.of("bad-entry")), request, new org.springframework.mock.web.MockHttpServletResponse()))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
        assertThatThrownBy(() -> controller.assistant("orders",
                Map.of("revision", 2, "messages", List.of(Map.of("role", "user", "text", "proposal"))), request, new org.springframework.mock.web.MockHttpServletResponse()))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(PipelineDraftError.REVISION_CONFLICT));
        assertThatThrownBy(() -> controller.assistant("orders",
                Map.of("revision", 1.5, "messages", List.of(Map.of("role", "user", "text", "proposal"))), request, new org.springframework.mock.web.MockHttpServletResponse()))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
        assertThatThrownBy(() -> controller.assistant("orders",
                Map.of("revision", 1, "messages", List.of(Map.of("role", "system", "text", "proposal"))), request, new org.springframework.mock.web.MockHttpServletResponse()))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
        assertThat(store.get("orders")).contains(draft());
    }

    @Test void blankBuilderCanHaveAUsefulAssistantConversationWithoutConfiguredSources() throws Exception {
        verifyBlankContext(false, 0);
    }
    @Test void blankBuilderIncludesDiscoveredSourcesBeforeAnInputTableIsSelected() throws Exception {
        verifyBlankContext(true, 2);
    }
    @Test void blankBuilderRequestsSelectionWhenThereAreTooManySources() throws Exception {
        verifyBlankContext(true, 4);
    }
    @Test void blankBuilderRequestsSelectionWhenThereAreTooManyTables() throws Exception {
        verifyBlankContext(true, 1, 41);
    }
    @Test void selectingATableRecoversFromALargeSingleSourceCatalog() throws Exception {
        verifyBlankContext(true, 1, 41, "orders_40");
    }
    @Test void blankDraftContinuesWhenASourceDisappearsDuringDiscovery() throws Exception {
        PipelineDraft configured = draft();
        PipelineDraft blank = new PipelineDraft("blank", 1, 1, PipelineDraft.Mode.WIZARD, "Blank", null, null,
                new PipelineDraft.Wizard(null, List.of(), List.of(), configured.wizard().output()),
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        var drafts = new PipelineApiTest.FakePipelineDraftStore();
        drafts.create(blank);
        var listed = new PipelineApiTest.FakeArtifactStore();
        listed.seed("version: tapstate/v1\nkind: source\nid: src0\nconnector: mysql\nmode: cdc\nconfig: {}\n");
        listed.seed("version: tapstate/v1\nkind: source\nid: src1\nconnector: mysql\nmode: cdc\nconfig: {}\n");
        AtomicInteger src1Reads = new AtomicInteger();
        ArtifactStore disappearingSource = new ArtifactStore() {
            public void saveAll(List<Resource> resources) { throw new AssertionError("must not write artifacts"); }
            public Optional<Resource> get(String id) {
                return id.equals("src1") && src1Reads.incrementAndGet() > 1 ? Optional.empty() : listed.get(id);
            }
            public List<Resource> list() { return listed.list(); }
        };
        var schema = new DiscoveredSourceModel("src0", "mysql", 1,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders",
                        List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of()))));
        SchemaStore schemaStore = new SchemaStore() {
            public void save(DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
            public Optional<DiscoveredSourceModel> get(String id) {
                return id.equals("src0") ? Optional.of(schema) : Optional.empty();
            }
        };
        var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
        var services = new PipelineApiTest.TestApp();
        var apply = new ApplyService(TapstateCatalog::load, disappearingSource, audit, schemaStore,
                PlanAdvisories.none(), SchemaDerivation.none());
        var sourceProjection = new SourceProjectionService(apply,
                services.artifactQueryService(disappearingSource),
                services.artifactMutationService(disappearingSource, audit),
                new SourceRepresentation(TapstateCatalog::load));
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(drafts,
                services.artifactQueryService(disappearingSource), audit, apply));
        beans.registerSingleton("sources", sourceProjection);
        beans.registerSingleton("schemas", new io.tapstate.control.core.SourceSchemaQueryService(disappearingSource, schemaStore));
        AtomicReference<Map<String, Object>> sentContext = new AtomicReference<>();
        AiProviderClient fake = new AiProviderClient() {
            public void check(AiProviderSettings ignored) { }
            public Optional<Map<String, Object>> propose(AiProviderSettings settings, List<Map<String, String>> messages,
                    Map<String, Object> context, java.util.function.Consumer<String> text) {
                sentContext.set(context);
                text.accept("I can continue with the Source that remains.");
                return Optional.empty();
            }
        };
        var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class),
                providerController(fake), fake, JsonMapper.builder().build());

        var response = controller.assistant("blank", Map.of("revision", 1,
                "messages", List.of(Map.of("role", "user", "text", "How do I start?"))),
                new MockHttpServletRequest("POST", "/pipelines/blank/draft:assistant"), new org.springframework.mock.web.MockHttpServletResponse());
        var output = new ByteArrayOutputStream();
        response.getBody().writeTo(output);

        List<?> availableSources = (List<?>) sentContext.get().get("sources");
        assertThat(availableSources).hasSize(1);
        assertThat(AssistantWizardJson.object(availableSources.getFirst())).containsEntry("sourceId", "src0");
        assertThat(sentContext.get()).containsEntry("proposalEnabled", true);
        assertThat(output.toString(StandardCharsets.UTF_8)).contains("I can continue with the Source that remains.",
                "finishReason").doesNotContain(ControlError.AI_PROVIDER_FAILED.code());
        assertThat(drafts.get("blank")).contains(blank);
    }
    @Test void persistedCrossSourceUnionRemainsInAssistantValidationScope() throws Exception {
        PipelineDraft base = new PipelineDraft("union", 1, 1, PipelineDraft.Mode.WIZARD, "Union", null, null,
                new PipelineDraft.Wizard(new PipelineDraft.Root("root", "src0", "orders", List.of("id"), List.of()),
                        List.of(), List.of(new PipelineDraft.Transform("merge", "union",
                                Map.of("from", List.of("src1.archive_orders")))),
                        new PipelineDraft.Output("atlas", Map.of("sourceId", "dst", "table", "orders", "writeMode", "upsert"))),
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        var drafts = new PipelineApiTest.FakePipelineDraftStore();
        drafts.create(base);
        var artifacts = new PipelineApiTest.FakeArtifactStore();
        artifacts.seed("version: tapstate/v1\nkind: source\nid: src0\nconnector: mysql\nmode: cdc\nconfig: {}\n");
        artifacts.seed("version: tapstate/v1\nkind: source\nid: src1\nconnector: mysql\nmode: cdc\nconfig: {}\n");
        artifacts.seed("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\nconfig: {}\n");
        Map<String, DiscoveredSourceModel> discovered = Map.of(
                "src0", new DiscoveredSourceModel("src0", "mysql", 1,
                        new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders",
                                List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of())))),
                "src1", new DiscoveredSourceModel("src1", "mysql", 1,
                        new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("archive_orders",
                                List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of())))));
        SchemaStore schemaStore = new SchemaStore() {
            public void save(DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
            public Optional<DiscoveredSourceModel> get(String id) { return Optional.ofNullable(discovered.get(id)); }
        };
        var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
        var services = new PipelineApiTest.TestApp();
        var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, schemaStore,
                PlanAdvisories.none(), SchemaDerivation.none());
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(drafts,
                services.artifactQueryService(artifacts), audit, apply));
        beans.registerSingleton("sources", new SourceProjectionService(apply,
                services.artifactQueryService(artifacts), services.artifactMutationService(artifacts, audit),
                new SourceRepresentation(TapstateCatalog::load)));
        beans.registerSingleton("schemas", new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore));
        AtomicReference<Map<String, Object>> sentContext = new AtomicReference<>();
        AiProviderClient fake = new AiProviderClient() {
            public void check(AiProviderSettings ignored) { }
            public Optional<Map<String, Object>> propose(AiProviderSettings settings, List<Map<String, String>> messages,
                    Map<String, Object> context, java.util.function.Consumer<String> text) {
                sentContext.set(context);
                text.accept("I will preserve the existing cross-Source union.");
                return Optional.empty();
            }
        };
        var mapper = JsonMapper.builder().build();
        var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class),
                providerController(fake), fake, mapper);

        var missingInventory = Map.<String, Object>of("currentWizard", Map.of("destinationSourceId", "dst"));
        var dependencies = controller.dependencies(base, missingInventory);
        assertThat(io.tapstate.control.core.ConversationDependencies.sourceIds(dependencies))
                .containsExactlyInAnyOrder("src0", "src1", "dst");
        assertThat(controller.sourceSnapshot().test(dependencies)).isTrue();
        var withCustomerSchema = controller.dependencies(base, Map.of("sources", List.of(Map.of(
                "sourceId", "src0", "tables", List.of(Map.of("name", "customers"))))));
        var withCustomerCandidate = controller.dependencies(base, Map.of("workingWizard", Map.of(
                "root", Map.of("source", "src0", "table", "customers", "keys", List.of("id")),
                "relations", List.of(), "transforms", List.of())));
        artifacts.seed("version: tapstate/v1\nkind: source\nid: src0\nconnector: mysql\nmode: cdc\nconfig: {}\ntables: [orders]\n");
        assertThat(controller.sourceSnapshot().test(dependencies)).isTrue();
        assertThat(controller.sourceSnapshot().test(withCustomerSchema)).isFalse();
        assertThat(controller.sourceSnapshot().test(withCustomerCandidate)).isFalse();
        assertThat(controller.sourceSnapshot().test(Set.of("src0"))).isFalse();
        artifacts.seed("version: tapstate/v1\nkind: source\nid: src0\nconnector: mysql\nmode: cdc\nconfig: {}\n");
        var response = controller.assistant("union", Map.of("revision", 1,
                "messages", List.of(Map.of("role", "user", "text", "Add a filter to orders"))),
                new MockHttpServletRequest("POST", "/pipelines/union/draft:assistant"), new org.springframework.mock.web.MockHttpServletResponse());
        response.getBody().writeTo(new ByteArrayOutputStream());
        Map<String, Object> candidate = AssistantWizardJson.view(
                AssistantWizardJson.object(PipelineDraftJson.write(mapper, base).get("wizard")));

        assertThat(controller.validate("union", 1, candidate)).containsEntry("valid", true);
        List<?> availableSources = (List<?>) sentContext.get().get("sources");
        assertThat(availableSources).extracting(source -> AssistantWizardJson.text(
                AssistantWizardJson.object(source).get("sourceId"))).containsExactly("src0", "src1");
        assertThat(drafts.get("union")).contains(base);
    }
    private void verifyBlankContext(boolean discovered, int sourceCount) throws Exception {
        verifyBlankContext(discovered, sourceCount, 1);
    }
    private void verifyBlankContext(boolean discovered, int sourceCount, int tableCount) throws Exception {
        verifyBlankContext(discovered, sourceCount, tableCount, null);
    }
    private void verifyBlankContext(boolean discovered, int sourceCount, int tableCount, String selectedTable) throws Exception {
        PipelineDraft configured = draft();
        PipelineDraft.Root selectedRoot = selectedTable == null ? null
                : new PipelineDraft.Root("root", "src0", selectedTable, List.of("id"), List.of());
        PipelineDraft blank = new PipelineDraft("blank", 1, 1, PipelineDraft.Mode.WIZARD, "Blank", null, null,
                new PipelineDraft.Wizard(selectedRoot, List.of(), List.of(), configured.wizard().output()),
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        var store = new PipelineApiTest.FakePipelineDraftStore();
        store.create(blank);
        var artifacts = new PipelineApiTest.FakeArtifactStore();
        artifacts.seed("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\nconfig: {}\n");
        for (int i = 0; i < sourceCount; i++) artifacts.seed("version: tapstate/v1\nkind: source\nid: src" + i + "\nconnector: mysql\nmode: cdc\nconfig: {}\n");
        AtomicInteger schemaReads = new AtomicInteger();
        var schemaStore = new SchemaStore() {
            public void save(DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
            public Optional<DiscoveredSourceModel> get(String id) {
                schemaReads.incrementAndGet();
                return discovered ? Optional.of(new DiscoveredSourceModel(id, "mysql", 1,
                        new io.tapstate.spi.store.SourceModel(java.util.stream.IntStream.range(0, tableCount)
                        .mapToObj(i -> {
                            String tableName = i == 0 ? "orders" : "orders_" + i;
                            List<io.tapstate.spi.store.SourceField> fields = selectedTable != null && !tableName.equals(selectedTable)
                                    ? java.util.stream.IntStream.range(0, 100).mapToObj(field ->
                                            new io.tapstate.spi.store.SourceField("field_" + "x".repeat(60) + field, "string")).toList()
                                    : List.of(new io.tapstate.spi.store.SourceField("id", "integer"));
                            return new io.tapstate.spi.store.SourceTable(tableName, fields, List.of("id"), List.of());
                        }).toList()))) : Optional.empty();
            }
        };
        var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
        var services = new PipelineApiTest.TestApp();
        var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, schemaStore,
                PlanAdvisories.none(), SchemaDerivation.none());
        var sources = new SourceProjectionService(apply,
                services.artifactQueryService(artifacts), services.artifactMutationService(artifacts, audit),
                new SourceRepresentation(TapstateCatalog::load));
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(store, services.artifactQueryService(artifacts), audit, apply));
        beans.registerSingleton("sources", sources);
        beans.registerSingleton("schemas", new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore));
        AtomicReference<Map<String, Object>> sentContext = new AtomicReference<>();
        AiProviderClient fake = new AiProviderClient() {
            public void check(AiProviderSettings ignored) { }
            public Optional<Map<String, Object>> propose(AiProviderSettings settings, List<Map<String, String>> messages,
                    Map<String, Object> context, java.util.function.Consumer<String> text) {
                sentContext.set(context);
                text.accept("Connect a PostgreSQL or MySQL Source and discover its schema to draft a pipeline.");
                return Optional.empty();
            }
        };
        var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class),
                providerController(fake), fake, JsonMapper.builder().build());
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/pipelines/blank/draft:assistant");
        var response = controller.assistant("blank", Map.of("revision", 1,
                "messages", List.of(Map.of("role", "user", "text", "Help me create a pipeline"))), request, new org.springframework.mock.web.MockHttpServletResponse());
        var output = new ByteArrayOutputStream();
        response.getBody().writeTo(output);
        String stream = output.toString(StandardCharsets.UTF_8);

        if (selectedTable == null) {
            assertThat(sentContext.get()).containsKey("currentWizard")
                    .containsEntry("proposalEnabled", discovered && sourceCount <= 3 && sourceCount * tableCount <= 40);
            if (sourceCount > 3 || sourceCount * tableCount > 40) assertThat(sentContext.get()).containsEntry("scopeSelectionRequired", true);
            else assertThat((List<?>) sentContext.get().get("sources")).hasSize(sourceCount);
        } else {
            assertThat(sentContext.get()).containsEntry("inputSelectionPending", false)
                    .containsEntry("proposalEnabled", true).doesNotContainKey("scopeSelectionRequired");
            List<?> selectedSources = (List<?>) sentContext.get().get("sources");
            assertThat(selectedSources).hasSize(1);
            List<?> selectedTables = (List<?>) AssistantWizardJson.object(selectedSources.getFirst()).get("tables");
            assertThat(selectedTables).hasSize(1);
            assertThat(AssistantWizardJson.object(selectedTables.getFirst())).containsEntry("name", selectedTable);
        }
        assertThat(schemaReads.get()).isEqualTo(sourceCount > 3 ? 0 : discovered ? sourceCount : 0);
        assertThat(stream).contains("Connect a PostgreSQL or MySQL Source", "data-status", "complete",
                "\"finishReason\":\"stop\"")
                .doesNotContain("data-proposal", "TS0210001", "\\\"type\\\":\\\"error\\\"");
        if (sourceCount == 2 && tableCount == 1) {
            var candidate = AssistantWizardJson.view(AssistantWizardJson.object(
                    PipelineDraftJson.write(JsonMapper.builder().build(), configured).get("wizard")));
            var root = new java.util.LinkedHashMap<>(AssistantWizardJson.object(candidate.get("root")));
            root.put("source", "src0");
            candidate.put("root", root);
            assertThat(controller.validate("blank", 1, candidate)).containsEntry("valid", true);
        }
        assertThat(store.get("blank")).contains(blank);
    }

    @Test void mysqlProposalStreamIsValidatedAndReleasesCapacityAfterEachBody() throws Exception {
        verifyValidatedStream("mysql");
    }

    @Test void assistantAssignsAnIdWhenTheModelOmitsOrReturnsABlankOne() throws Exception {
        verifyValidatedStream("mysql", true);
    }

    @Test void postgresProposalStreamUsesOnlyItsDiscoveredSchema() throws Exception {
        verifyValidatedStream("postgres");
    }

    @Test void conversationContinuesWhenADraftReferencesADeletedSource() throws Exception {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        store.create(draft());
        var artifacts = new PipelineApiTest.FakeArtifactStore();
        SchemaStore schemaStore = new SchemaStore() {
            public void save(DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
            public Optional<DiscoveredSourceModel> get(String id) { return Optional.empty(); }
        };
        var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
        var services = new PipelineApiTest.TestApp();
        var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, schemaStore,
                PlanAdvisories.none(), SchemaDerivation.none());
        var sources = new SourceProjectionService(apply,
                services.artifactQueryService(artifacts), services.artifactMutationService(artifacts, audit),
                new SourceRepresentation(TapstateCatalog::load));
        var schemas = new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore);
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(store));
        beans.registerSingleton("sources", sources);
        beans.registerSingleton("schemas", schemas);
        AtomicReference<Map<String, Object>> sentContext = new AtomicReference<>();
        AiProviderClient fake = new AiProviderClient() {
            public void check(AiProviderSettings ignored) { }
            public Optional<Map<String, Object>> propose(AiProviderSettings settings, List<Map<String, String>> messages,
                    Map<String, Object> context, java.util.function.Consumer<String> text) {
                sentContext.set(context);
                text.accept("I can still help with the remaining pipeline settings.");
                return Optional.empty();
            }
        };
        var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class),
                providerController(fake), fake, JsonMapper.builder().build());

        var response = controller.assistant("orders", Map.of("revision", 1,
                "messages", List.of(Map.of("role", "user", "text", "How should I configure this pipeline?"))),
                new MockHttpServletRequest("POST", "/pipelines/orders/draft:assistant"), new org.springframework.mock.web.MockHttpServletResponse());
        var output = new ByteArrayOutputStream();
        response.getBody().writeTo(output);

        assertThat(sentContext.get()).containsEntry("sources", List.of()).containsEntry("proposalEnabled", false);
        assertThat(output.toString(StandardCharsets.UTF_8)).contains("I can still help", "finishReason");
    }

    @Test void crossBranchDuplicateUnionCannotBecomeAProposalWithOrWithoutADestination() throws Exception {
        for (boolean unfinished : List.of(false, true)) {
            PipelineDraft configured = draft();
            PipelineDraft.Related archive = new PipelineDraft.Related("archive", "root", "src", "archive_orders",
                    new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("id", "id")),
                            PipelineDraft.Shape.OBJECT, "archive", List.of()), List.of());
            PipelineDraft base = new PipelineDraft(configured.pipelineId(), 1, 1, PipelineDraft.Mode.WIZARD,
                    configured.name(), null, null, new PipelineDraft.Wizard(configured.wizard().root(),
                            List.of(archive), List.of(), unfinished
                                    ? new PipelineDraft.Output("atlas", Map.of()) : configured.wizard().output()),
                    null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
            var store = new PipelineApiTest.FakePipelineDraftStore();
            store.create(base);
            var artifacts = new PipelineApiTest.FakeArtifactStore();
            artifacts.seed("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\nconfig: {}\n");
            artifacts.seed("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\nconfig: {}\n");
            var schema = new DiscoveredSourceModel("src", "mysql", 1, new io.tapstate.spi.store.SourceModel(
                    List.of("orders", "archive_orders", "extra_orders").stream()
                            .map(table -> new io.tapstate.spi.store.SourceTable(table,
                                    List.of(new io.tapstate.spi.store.SourceField("id", "integer")),
                                    List.of("id"), List.of())).toList()));
            SchemaStore schemaStore = new SchemaStore() {
                public void save(DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
                public Optional<DiscoveredSourceModel> get(String id) {
                    return "src".equals(id) ? Optional.of(schema) : Optional.empty();
                }
            };
            var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
            var services = new PipelineApiTest.TestApp();
            var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, schemaStore,
                    PlanAdvisories.none(), SchemaDerivation.none());
            var beans = new DefaultListableBeanFactory();
            beans.registerSingleton("drafts", new PipelineDraftService(store,
                    services.artifactQueryService(artifacts), audit, apply));
            beans.registerSingleton("sources", new SourceProjectionService(apply,
                    services.artifactQueryService(artifacts), services.artifactMutationService(artifacts, audit),
                    new SourceRepresentation(TapstateCatalog::load)));
            beans.registerSingleton("schemas", new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore));
            var mapper = JsonMapper.builder().build();
            Map<String, Object> candidate = AssistantWizardJson.view(
                    AssistantWizardJson.object(PipelineDraftJson.write(mapper, base).get("wizard")));
            AiProviderClient fake = new AiProviderClient() {
                public void check(AiProviderSettings ignored) { }
                public Optional<Map<String, Object>> propose(AiProviderSettings settings,
                        List<Map<String, String>> messages, Map<String, Object> context,
                        java.util.function.Consumer<String> text) {
                    return Optional.of(candidate);
                }
            };
            var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                    beans.getBeanProvider(SourceProjectionService.class),
                    beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class),
                    providerController(fake), fake, mapper);
            Map<String, Object> root = new java.util.LinkedHashMap<>(AssistantWizardJson.object(candidate.get("root")));
            candidate.put("root", root);
            for (String input : List.of("src.extra_orders", "src.archive_orders")) {
                root.put("transforms", List.of(Map.of("id", "merge", "name", "union", "type", "union",
                        "enabled", true, "config", Map.of("union", Map.of("from", List.of(input))))));
                Map<String, Object> result = controller.validate("orders", 1, candidate);
                if (input.equals("src.extra_orders")) {
                    assertThat(result).as("distinct input with unfinished destination %s", unfinished)
                            .containsEntry("valid", true).containsKey("candidateWizard");
                    continue;
                }
                assertThat(result).containsEntry("valid", false).doesNotContainKey("candidateWizard");
                List<?> diagnostics = (List<?>) AssistantWizardJson.object(result.get("validation")).get("diagnostics");
                assertThat(diagnostics).hasSize(1);
                Map<String, Object> diagnostic = AssistantWizardJson.object(diagnostics.getFirst());
                assertThat(diagnostic).containsEntry("code", PipelineDraftError.INVALID.code());
                assertThat(AssistantWizardJson.object(diagnostic.get("params"))).containsEntry("reason",
                        "wizard union input duplicates an existing pipeline input");
            }
            var output = new ByteArrayOutputStream();
            controller.assistant("orders", Map.of("revision", 1,
                    "messages", List.of(Map.of("role", "user", "text", "Merge archive orders"))),
                    new MockHttpServletRequest("POST", "/pipelines/orders/draft:assistant"), new org.springframework.mock.web.MockHttpServletResponse())
                    .getBody().writeTo(output);
            assertThat(output.toString(StandardCharsets.UTF_8))
                    .contains(PipelineDraftError.INVALID.code(), "wizard union input duplicates an existing pipeline input",
                            "\"state\":\"needs-input\"", "\"finishReason\":\"stop\"", "[DONE]")
                    .doesNotContain("data-proposal");
            assertThat(store.get("orders")).contains(base);
        }
    }

    private static void verifyValidatedStream(String connector) throws Exception {
        verifyValidatedStream(connector, false);
    }

    private static void verifyValidatedStream(String connector, boolean missingTransformId) throws Exception {
        verifyValidatedStream(connector, missingTransformId, false);
    }

    @Test void revokedContextDuringInvalidCandidateValidationCannotPublishDiagnostics() throws Exception {
        verifyValidatedStream("mysql", false, true);
    }

    private static void verifyValidatedStream(String connector, boolean missingTransformId,
            boolean revokeDuringValidation) throws Exception {
        verifyValidatedStream(connector, missingTransformId, revokeDuringValidation, false);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"mysql", "postgres"})
    void managedPipelineAssistantStreamsAndValidatesAProposalAcrossTurns(String connector) throws Exception {
        verifyValidatedStream(connector, false, false, true);
    }

    private static void verifyValidatedStream(String connector, boolean missingTransformId,
            boolean revokeDuringValidation, boolean managed) throws Exception {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        PipelineDraft base = draft(); store.create(base);
        var artifacts = new PipelineApiTest.FakeArtifactStore();
        artifacts.seed("version: tapstate/v1\nkind: source\nid: src\nconnector: " + connector + "\nmode: cdc\nconfig: {}\n");
        artifacts.seed("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\nconfig: {}\n");
        var schema = new DiscoveredSourceModel("src", connector, 1,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders",
                        List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of()),
                        new io.tapstate.spi.store.SourceTable("archive_orders",
                                List.of(new io.tapstate.spi.store.SourceField("id", "integer")),
                                List.of("id"), List.of()))));
        SchemaStore schemaStore = new SchemaStore() {
            public void save(DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
            public Optional<DiscoveredSourceModel> get(String id) { return Optional.of(schema); }
        };
        var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
        var services = new PipelineApiTest.TestApp();
        var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, schemaStore,
                PlanAdvisories.none(), SchemaDerivation.none());
        var sources = new SourceProjectionService(apply,
                services.artifactQueryService(artifacts), services.artifactMutationService(artifacts, audit),
                new SourceRepresentation(TapstateCatalog::load));
        var schemas = new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore);
        var beans = new DefaultListableBeanFactory();
        var draftService = org.mockito.Mockito.spy(new PipelineDraftService(store,
                services.artifactQueryService(artifacts), audit, apply));
        beans.registerSingleton("drafts", draftService);
        beans.registerSingleton("sources", sources);
        beans.registerSingleton("schemas", schemas);
        var mapper = JsonMapper.builder().build();
        Map<String, Object> candidate = AssistantWizardJson.view(
                AssistantWizardJson.object(PipelineDraftJson.write(mapper, base).get("wizard")));
        candidate.put("destinationTable", "customer_orders");
        var candidateInput = new java.util.LinkedHashMap<>(PipelineDraftJson.write(mapper, base));
        candidateInput.put("wizard", AssistantWizardJson.wire(candidate,
                AssistantWizardJson.object(candidateInput.get("wizard"))));
        try {
            draftService.previewCandidate("orders", PipelineDraftJson.read(mapper, candidateInput,
                    "orders", 1, base.updatedBy()));
        } catch (TapstateException invalid) {
            throw new AssertionError(invalid.getMessage(), invalid);
        }
        AtomicBoolean active = new AtomicBoolean(true);
        if (revokeDuringValidation) {
            org.mockito.Mockito.doAnswer(invocation -> {
                active.set(false);
                throw AiProviderService.error(ControlError.AI_INVALID_PROPOSAL);
            }).when(draftService).previewCandidate(org.mockito.ArgumentMatchers.eq("orders"),
                    org.mockito.ArgumentMatchers.any(PipelineDraft.class));
        }
        AtomicReference<Map<String, Object>> sentContext = new AtomicReference<>();
        AtomicReference<Map<String, Object>> proposedCandidate = new AtomicReference<>(candidate);
        AtomicBoolean providerFailure = new AtomicBoolean();
        AtomicInteger providerCalls = new AtomicInteger();
        AiProviderClient fake = new AiProviderClient() {
            public void check(AiProviderSettings ignored) { }
            public Optional<Map<String, Object>> propose(AiProviderSettings settings, List<Map<String, String>> messages,
                    Map<String, Object> context, java.util.function.Consumer<String> text) {
                if (managed) {
                    assertThat(settings.model()).isEqualTo("global.moonshotai.kimi-k3");
                    assertThat(settings.apiKey()).isNull();
                    assertThat(messages.size()).isEqualTo(3);
                    assertThat(messages.get(1)).containsEntry("role", "assistant")
                            .containsEntry("content", "I found the orders table.");
                }
                providerCalls.incrementAndGet();
                sentContext.set(context);
                text.accept("I used the selected schema.");
                if (providerFailure.get()) throw AiProviderService.error(ControlError.AI_INVALID_PROPOSAL);
                return Optional.of(proposedCandidate.get());
            }
        };
        var byok = managed ? org.mockito.Mockito.mock(AiProviderClient.class) : fake;
        Runnable guard = () -> {
            if (!active.get()) throw AiProviderService.error(ControlError.UNAUTHENTICATED);
        };
        AiProviderController providers;
        if (managed) {
            var managedService = org.mockito.Mockito.mock(AiProviderService.class);
            beans.registerSingleton("mode", AuthenticationMode.CLOUD);
            beans.registerSingleton("managed", new io.tapstate.control.core.ManagedAiProvider(new AiProviderSettings(
                    "bedrock-managed", "https://bedrock-runtime.ap-southeast-1.amazonaws.com/openai/v1",
                    "global.moonshotai.kimi-k3", null), fake));
            providers = new AiProviderController(null, null, beans.getBeanProvider(AuthenticationMode.class),
                    byok, null, beans.getBeanProvider(io.tapstate.control.core.ManagedAiProvider.class), "manager") {
                @Override Workspace workspace(jakarta.servlet.http.HttpServletRequest request) {
                    return new Workspace("workspace", guard);
                }
                @Override AiProviderService service() { return managedService; }
            };
        } else providers = providerController(fake, guard);
        var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class),
                providers, byok, mapper);
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/pipelines/orders/draft:assistant");
        Map<String, Object> body = Map.of("revision", 1,
                "messages", managed ? List.of(Map.of("role", "user", "text", "Find the orders table"),
                        Map.of("role", "assistant", "text", "I found the orders table."),
                        Map.of("role", "user", "text", "Rename the destination"))
                        : List.of(Map.of("role", "user", "text", "Rename the destination")));
        if (revokeDuringValidation) {
            for (int attempt = 0; attempt < 5; attempt++) {
                active.set(true);
                var output = new ByteArrayOutputStream();
                controller.assistant("orders", body, request, new org.springframework.mock.web.MockHttpServletResponse()).getBody().writeTo(output);
                assertThat(active).isFalse();
                assertThat(output.toString(StandardCharsets.UTF_8))
                        .contains(ControlError.UNAUTHENTICATED.code(), "\"finishReason\":\"error\"", "[DONE]")
                        .doesNotContain("needs-input", "data-proposal", ControlError.AI_OVERLOADED.code());
            }
            return;
        }
        var responses = new java.util.ArrayList<org.springframework.http.ResponseEntity<org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody>>();

        for (int index = 0; index < 5; index++) responses.add(controller.assistant("orders", body, request, new org.springframework.mock.web.MockHttpServletResponse()));

        assertThat(responses.getFirst().getHeaders().getContentType()).isNotNull();
        assertThat(responses.getFirst().getHeaders().getContentType().isCompatibleWith(MediaType.TEXT_EVENT_STREAM)).isTrue();
        assertThat(responses.getFirst().getHeaders().getFirst("x-vercel-ai-ui-message-stream")).isEqualTo("v1");
        for (int index = 0; index < responses.size(); index++) {
            var response = responses.get(index);
            var output = new ByteArrayOutputStream();
            response.getBody().writeTo(output);
            String stream = output.toString(StandardCharsets.UTF_8);
            assertThat(stream).as("completed assistant SSE stream").contains("data-proposal");
            assertThat(stream.indexOf("\"type\":\"start\"")).isLessThan(stream.indexOf("\"type\":\"data-proposal\""));
            assertThat(stream.indexOf("\"type\":\"data-proposal\"")).isLessThan(stream.indexOf("\"type\":\"finish\""));
            assertThat(stream).contains("I used the selected schema.", "customer_orders", "\"finishReason\":\"stop\"").doesNotContain("sk-test", "private-row");
            String fixturePath = System.getProperty("tapstate.assistant.stream-output");
            if (connector.equals("mysql") && index == 0 && fixturePath != null && !fixturePath.isBlank()) {
                Path fixture = Path.of(fixturePath);
                if (fixture.getParent() != null) Files.createDirectories(fixture.getParent());
                Files.write(fixture, output.toByteArray());
            }
        }

        Map<String, Object> unionCandidate = new java.util.LinkedHashMap<>(candidate);
        unionCandidate.put("transforms", List.of(Map.of("id", "merge-orders", "name", "union",
                "type", "union", "enabled", true,
                "config", Map.of("union", Map.of("from", List.of("src.archive_orders"))))));
        Map<String, Object> unionResult = controller.validate("orders", 1, unionCandidate);
        assertThat(unionResult).containsEntry("valid", true);
        assertThat(AssistantWizardJson.object(unionResult.get("diff")).get("after").toString())
                .contains("type: union", "src.archive_orders");
        Map<String, Object> normalizedUnion = AssistantWizardJson.object(
                AssistantWizardJson.list(AssistantWizardJson.object(unionResult.get("candidateWizard")).get("transforms"))
                        .getFirst());
        Map<String, Object> unionConfig = AssistantWizardJson.object(
                AssistantWizardJson.object(normalizedUnion.get("config")).get("union"));
        assertThat(AssistantWizardJson.list(unionConfig.get("from"))).containsExactly("src.archive_orders");
        Map<String, Object> unavailableUnion = new java.util.LinkedHashMap<>(candidate);
        unavailableUnion.put("transforms", List.of(Map.of("id", "merge-orders", "name", "union",
                "type", "union", "enabled", true,
                "config", Map.of("union", Map.of("from", List.of("src.missing_orders"))))));
        Map<String, Object> unavailableResult = controller.validate("orders", 1, unavailableUnion);
        assertThat(unavailableResult).containsEntry("valid", false);
        List<?> unavailableDiagnostics = (List<?>) AssistantWizardJson.object(unavailableResult.get("validation"))
                .get("diagnostics");
        Map<String, Object> unavailableDiagnostic = AssistantWizardJson.object(unavailableDiagnostics.getFirst());
        assertThat(unavailableDiagnostic).containsEntry("code", PipelineDraftError.INVALID.code());
        assertThat(AssistantWizardJson.object(unavailableDiagnostic.get("params"))).containsEntry("reason",
                "wizard union input must reference a table in a selected Source schema");

        if (missingTransformId) {
            for (boolean blankId : List.of(false, true)) {
                Map<String, Object> incompleteCandidate = new java.util.LinkedHashMap<>(candidate);
                Map<String, Object> incompleteRoot = new java.util.LinkedHashMap<>(
                        AssistantWizardJson.object(candidate.get("root")));
                Map<String, Object> transformInput = new java.util.LinkedHashMap<>();
                if (blankId) transformInput.put("id", "");
                transformInput.put("name", "filter");
                transformInput.put("type", "filter");
                transformInput.put("enabled", true);
                transformInput.put("config", Map.of("filter", Map.of("expr", "true")));
                incompleteRoot.put("transforms", List.of(transformInput));
                incompleteCandidate.put("root", incompleteRoot);
                proposedCandidate.set(incompleteCandidate);

                var missingIdOutput = new ByteArrayOutputStream();
                controller.assistant("orders", body, request, new org.springframework.mock.web.MockHttpServletResponse()).getBody().writeTo(missingIdOutput);
                String missingIdStream = missingIdOutput.toString(StandardCharsets.UTF_8);
                assertThat(missingIdStream).contains("data-proposal", "\"finishReason\":\"stop\"")
                        .doesNotContain(ControlError.AI_INVALID_PROPOSAL.code());

                Map<String, Object> validated = controller.validate("orders", 1, incompleteCandidate);
                Map<String, Object> normalized = AssistantWizardJson.object(validated.get("candidateWizard"));
                Map<String, Object> normalizedRoot = AssistantWizardJson.object(normalized.get("root"));
                Map<String, Object> transform = AssistantWizardJson.object(
                        AssistantWizardJson.list(normalizedRoot.get("transforms")).getFirst());
                assertThat(AssistantWizardJson.text(transform.get("id"))).isNotBlank();
            }
        }

        proposedCandidate.set(Map.of());
        var emptyCandidateResponse = controller.assistant("orders", body, request, new org.springframework.mock.web.MockHttpServletResponse());
        var emptyCandidateOutput = new ByteArrayOutputStream();
        emptyCandidateResponse.getBody().writeTo(emptyCandidateOutput);
        String emptyCandidateStream = emptyCandidateOutput.toString(StandardCharsets.UTF_8);
        assertThat(emptyCandidateStream).contains(ControlError.AI_INVALID_PROPOSAL.code(), "\"state\":\"needs-input\"", "\"finishReason\":\"stop\"")
                .doesNotContain("data-proposal", "\"type\":\"error\"", "\"state\":\"complete\"");
        assertThat(store.get("orders")).contains(base);
        providerFailure.set(true);
        var failedOutput = new ByteArrayOutputStream();
        controller.assistant("orders", body, request, new org.springframework.mock.web.MockHttpServletResponse()).getBody().writeTo(failedOutput);
        String failedStream = failedOutput.toString(StandardCharsets.UTF_8);
        assertThat(failedStream).contains(ControlError.AI_INVALID_PROPOSAL.code(), "\"finishReason\":\"error\"")
                .doesNotContain("data-proposal", "customer_orders");
        providerFailure.set(false);

        AtomicInteger writes = new AtomicInteger();
        OutputStream disconnected = new OutputStream() {
            @Override public void write(int value) throws IOException { throw new IOException("disconnected"); }
            @Override public void write(byte[] bytes, int offset, int length) throws IOException {
                if (writes.incrementAndGet() == 5) throw new IOException("disconnected");
            }
        };
        controller.assistant("orders", body, request, new org.springframework.mock.web.MockHttpServletResponse()).getBody().writeTo(disconnected);
        assertThat(providerCalls).hasValue(8 + (missingTransformId ? 2 : 0));
        assertThat(failedStream).doesNotContain("sk-test");
        assertThat(store.get("orders")).contains(base);

        Map<String, Object> invalidExpressionCandidate = new java.util.LinkedHashMap<>(candidate);
        invalidExpressionCandidate.put("transforms", List.of(Map.of(
                "id", "assistant-filter", "name", "filter", "type", "filter", "enabled", true,
                "config", Map.of("filter", Map.of("expr", "afterr.region == 'US'")))));
        proposedCandidate.set(invalidExpressionCandidate);
        var invalidExpressionStreamOutput = new ByteArrayOutputStream();
        controller.assistant("orders", body, request, new org.springframework.mock.web.MockHttpServletResponse()).getBody().writeTo(invalidExpressionStreamOutput);
        String invalidExpressionStream = invalidExpressionStreamOutput.toString(StandardCharsets.UTF_8);
        assertThat(invalidExpressionStream).contains("TS0010010", "transforms[0].expr", "\"state\":\"needs-input\"", "\"finishReason\":\"stop\"")
                .doesNotContain("data-proposal", "afterr.region");
        assertThat(invalidExpressionStream).doesNotContain("\"type\":\"error\"");
        assertThat(store.get("orders")).contains(base);
        assertThat(sentContext.get()).containsKey("sources").containsKey("currentWizard");
        assertThat(sentContext.toString()).doesNotContain("sk-test", "private-row");
        assertThat(store.get("orders")).contains(base);

        Map<String, Object> invalidCandidate = new java.util.LinkedHashMap<>(candidate);
        Map<String, Object> invalidRoot = new java.util.LinkedHashMap<>(AssistantWizardJson.object(candidate.get("root")));
        invalidRoot.put("table", "not-in-the-discovered-schema");
        invalidCandidate.put("root", invalidRoot);
        assertThat(controller.validate("orders", 1, invalidCandidate)).containsEntry("valid", false)
                .doesNotContainKey("candidateWizard");
        assertThat(store.get("orders")).contains(base);
    }

    @Test void revisionConflictPrecedesParsingAndNeverWrites() {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        var draft = draft(); store.create(draft);
        var controller = controller(new PipelineDraftService(store));
        assertThatThrownBy(() -> controller.validate("orders", 2, Map.of()))
                .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(PipelineDraftError.REVISION_CONFLICT));
        assertThat(store.get("orders")).contains(draft);
    }
    @Test void incompleteCandidateIsNotApplicableAndDoesNotSave() {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        var draft = draft(); store.create(draft);
        var result = controller(new PipelineDraftService(store)).validate("orders", 1, Map.of("root", Map.of()));
        assertThat(result).containsEntry("valid", false).doesNotContainKey("candidateWizard");
        assertThat(store.get("orders")).contains(draft);
    }

    @Test void malformedWizardShapeIsReturnedAsAnInvalidProposal() {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        var draft = draft(); store.create(draft);
        var mapper = JsonMapper.builder().build();
        Map<String, Object> candidate = AssistantWizardJson.view(
                AssistantWizardJson.object(PipelineDraftJson.write(mapper, draft).get("wizard")));
        Map<String, Object> root = new java.util.LinkedHashMap<>(AssistantWizardJson.object(candidate.get("root")));
        root.put("columns", "not-an-array");
        candidate.put("root", root);

        Map<String, Object> result = controller(new PipelineDraftService(store)).validate("orders", 1, candidate);

        assertThat(result).containsEntry("valid", false).doesNotContainKey("candidateWizard");
        List<?> diagnostics = (List<?>) AssistantWizardJson.object(result.get("validation")).get("diagnostics");
        assertThat(AssistantWizardJson.object(diagnostics.getFirst()))
                .containsEntry("code", ControlError.AI_INVALID_PROPOSAL.code());
    }

    private record ValidationFixture(
            PipelineApiTest.FakePipelineDraftStore store,
            PipelineDraft base,
            PipelineAssistantController controller,
            Map<String, Object> view) { }

    private static ValidationFixture ordersValidationFixture() {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        var base = draft();
        store.create(base);
        var artifacts = new PipelineApiTest.FakeArtifactStore();
        artifacts.seed("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nconfig: {}\n");
        var schema = new io.tapstate.spi.store.DiscoveredSourceModel("src", "mysql", 1,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders",
                        List.of(new io.tapstate.spi.store.SourceField("id", "integer"),
                                new io.tapstate.spi.store.SourceField("Db", "string")), List.of("id"), List.of()))));
        var schemaStore = new io.tapstate.spi.store.SchemaStore() {
            public void save(io.tapstate.spi.store.DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
            public java.util.Optional<io.tapstate.spi.store.DiscoveredSourceModel> get(String id) { return java.util.Optional.of(schema); }
        };
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(store));
        beans.registerSingleton("schemas", new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore));
        var mapper = JsonMapper.builder().build();
        var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class), null,
                new OpenAiCompatibleClient(), mapper);
        Map<String, Object> view = AssistantWizardJson.view(AssistantWizardJson.object(PipelineDraftJson.write(mapper, base).get("wizard")));
        view.put("destinationTable", "changed_orders");
        return new ValidationFixture(store, base, controller, view);
    }

    @Test void validCandidateGetsServerDiffWithoutSavingOrPublishing() {
        ValidationFixture fixture = ordersValidationFixture();
        var controller = fixture.controller();
        var view = fixture.view();
        var result = controller.validate("orders", 1, view);
        assertThat(result).containsEntry("valid", true).containsKey("candidateWizard");
        assertThat(AssistantWizardJson.object(result.get("diff")).get("after").toString()).contains("changed_orders");
        assertThat(fixture.store().get("orders")).contains(fixture.base());

        for (String arrayField : List.of("relations", "transforms")) {
            Map<String, Object> nullArrayCandidate = new java.util.LinkedHashMap<>(view);
            nullArrayCandidate.put(arrayField, null);
            Map<String, Object> invalidArray = controller.validate("orders", 1, nullArrayCandidate);
            assertThat(invalidArray).containsEntry("valid", false).doesNotContainKey("candidateWizard");
            List<?> arrayDiagnostics = (List<?>) AssistantWizardJson.object(invalidArray.get("validation")).get("diagnostics");
            assertThat(arrayDiagnostics).as("null %s must not normalize into an empty array", arrayField).hasSize(2);
            assertThat(AssistantWizardJson.object(arrayDiagnostics.getFirst()))
                    .containsEntry("code", ControlError.AI_INVALID_PROPOSAL.code());
            assertThat(AssistantWizardJson.object(arrayDiagnostics.get(1)))
                    .containsEntry("code", ControlError.MALFORMED_REQUEST.code())
                    .containsEntry("path", arrayField)
                    .containsEntry("reasonId", "expected-array");
        }

        Map<String, Object> nullRootTransforms = new java.util.LinkedHashMap<>(view);
        Map<String, Object> nullRoot = new java.util.LinkedHashMap<>(AssistantWizardJson.object(view.get("root")));
        nullRoot.put("transforms", null);
        nullRootTransforms.put("root", nullRoot);
        assertThat(controller.validate("orders", 1, nullRootTransforms))
                .containsEntry("valid", false).doesNotContainKey("candidateWizard");

        Map<String, Object> relation = new java.util.LinkedHashMap<>(Map.ofEntries(
                Map.entry("source", "src"), Map.entry("table", "orders"),
                Map.entry("type", "flatten"), Map.entry("primaryKey", List.of("id")), Map.entry("arrayKey", List.of()),
                Map.entry("targetField", ""), Map.entry("key", "id"), Map.entry("parentKey", "id"),
                Map.entry("parentTable", "orders"), Map.entry("preProcessing", List.of()),
                Map.entry("conditions", List.of(Map.of("childKey", "id", "parentKey", "id"))),
                Map.entry("transforms", List.of()), Map.entry("children", List.of())));
        Map<String, Object> relationCandidate = new java.util.LinkedHashMap<>(view);
        relationCandidate.put("relations", List.of(relation));
        Map<String, Object> relationResult = controller.validate("orders", 1, relationCandidate);
        assertThat(relationResult).containsEntry("valid", true);
        Map<String, Object> normalizedRelation = AssistantWizardJson.object(
                AssistantWizardJson.list(AssistantWizardJson.object(relationResult.get("candidateWizard")).get("relations"))
                        .getFirst());
        assertThat(AssistantWizardJson.text(normalizedRelation.get("id"))).isNotBlank();
        for (String arrayField : List.of("transforms", "children")) {
            Map<String, Object> nullRelationArray = new java.util.LinkedHashMap<>(relation);
            nullRelationArray.put(arrayField, null);
            Map<String, Object> nullRelationCandidate = new java.util.LinkedHashMap<>(view);
            nullRelationCandidate.put("relations", List.of(nullRelationArray));
            assertThat(controller.validate("orders", 1, nullRelationCandidate))
                    .as("null relation %s must not be normalized into an empty array", arrayField)
                    .containsEntry("valid", false).doesNotContainKey("candidateWizard");
        }
    }

    @Test void validCandidateValidatesMapTransformsRedactsInvalidExpressionsAndRejectsUnselectedDestination() {
        ValidationFixture fixture = ordersValidationFixture();
        var controller = fixture.controller();
        var view = fixture.view();

        Map<String, Object> mapTransform = new java.util.LinkedHashMap<>(Map.of("id", "assistant-map", "name", "map",
                "type", "map", "enabled", true, "config", Map.of("map", Map.of("fields", List.of(Map.of(
                        "id", "name-rule", "outputField", "name", "ruleType", "rename", "value", "$Db")),
                        "passthroughUnlisted", true))));
        Map<String, Object> mapCandidate = new java.util.LinkedHashMap<>(view);
        Map<String, Object> mappedRoot = new java.util.LinkedHashMap<>(AssistantWizardJson.object(view.get("root")));
        mappedRoot.put("transforms", List.of(mapTransform));
        mapCandidate.put("root", mappedRoot);
        Map<String, Object> mapResult = controller.validate("orders", 1, mapCandidate);
        assertThat(mapResult).containsEntry("valid", true);
        assertThat(AssistantWizardJson.object(mapResult.get("diff")).get("after").toString())
                .contains("name", "$Db");
        Map<String, Object> nullMapFields = new java.util.LinkedHashMap<>(view);
        Map<String, Object> invalidMapTransform = new java.util.LinkedHashMap<>(mapTransform);
        Map<String, Object> mapConfig = new java.util.LinkedHashMap<>(AssistantWizardJson.object(invalidMapTransform.get("config")));
        Map<String, Object> mapBody = new java.util.LinkedHashMap<>(AssistantWizardJson.object(mapConfig.get("map")));
        mapBody.put("fields", null);
        mapConfig.put("map", mapBody);
        invalidMapTransform.put("config", mapConfig);
        nullMapFields.put("transforms", List.of(invalidMapTransform));
        assertThat(controller.validate("orders", 1, nullMapFields))
                .containsEntry("valid", false).doesNotContainKey("candidateWizard");

        Map<String, Object> invalidExpressionCandidate = new java.util.LinkedHashMap<>(view);
        invalidExpressionCandidate.put("transforms", List.of(Map.of(
                "id", "assistant-filter", "name", "filter", "type", "filter", "enabled", true,
                "config", Map.of("filter", Map.of("expr", "afterr.region == 'US'")))));
        Map<String, Object> invalidExpression = controller.validate("orders", 1, invalidExpressionCandidate);
        assertThat(invalidExpression).containsEntry("valid", false).doesNotContainKey("candidateWizard");
        Map<String, Object> expressionValidation = AssistantWizardJson.object(invalidExpression.get("validation"));
        List<?> expressionDiagnostics = (List<?>) expressionValidation.get("diagnostics");
        assertThat(expressionDiagnostics).hasSize(1);
        Map<String, Object> expressionDiagnostic = AssistantWizardJson.object(expressionDiagnostics.getFirst());
        assertThat(expressionDiagnostic).containsEntry("code", "TS0010010")
                .containsEntry("path", "transforms[0].expr");
        assertThat(AssistantWizardJson.text(expressionDiagnostic.get("message")))
                .contains("TS0010010", "transforms[0].expr").doesNotContain("afterr.region");
        assertThat(AssistantWizardJson.text(expressionDiagnostic.get("solution")))
                .isNotBlank().doesNotContain("afterr.region");
        assertThat(AssistantWizardJson.object(expressionDiagnostic.get("params")))
                .containsEntry("path", "transforms[0].expr")
                .doesNotContainKeys("expr", "detail");

        view.put("destinationSourceId", "unselected-destination");
        assertThat(controller.validate("orders", 1, view)).containsEntry("valid", false).doesNotContainKey("candidateWizard");
    }

    @Test void candidateKeepsAnUnsetDestinationWhenStoredOutputHasNoSourceId() {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        PipelineDraft configured = draft();
        PipelineDraft unfinished = new PipelineDraft("unfinished", configured.schemaVersion(), 1,
                configured.mode(), "Unfinished", null, configured.graph(),
                new PipelineDraft.Wizard(configured.wizard().root(), List.of(), List.of(),
                        new PipelineDraft.Output("atlas", Map.of())),
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        store.create(unfinished);
        var artifacts = new PipelineApiTest.FakeArtifactStore();
        artifacts.seed("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\nconfig: {}\n");
        var schema = new DiscoveredSourceModel("src", "mysql", 1,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders",
                        List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of()))));
        SchemaStore schemaStore = new SchemaStore() {
            public void save(DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
            public Optional<DiscoveredSourceModel> get(String id) { return Optional.of(schema); }
        };
        var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
        var services = new PipelineApiTest.TestApp();
        var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, schemaStore,
                PlanAdvisories.none(), SchemaDerivation.none());
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(store, services.artifactQueryService(artifacts), audit, apply));
        beans.registerSingleton("schemas", new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore));
        var mapper = JsonMapper.builder().build();
        var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class), null,
                new OpenAiCompatibleClient(), mapper);
        Map<String, Object> view = AssistantWizardJson.view(AssistantWizardJson.object(
                PipelineDraftJson.write(mapper, unfinished).get("wizard")));

        assertThat(controller.validate("unfinished", 1, view)).containsEntry("valid", true)
                .containsKey("candidateWizard");

        Map<String, Object> aggregateProposal = new java.util.LinkedHashMap<>(view);
        aggregateProposal.put("transforms", List.of(Map.of(
                "id", "totals",
                "name", "aggregate",
                "type", "aggregate",
                "enabled", true,
                "config", Map.of("aggregate", Map.of(
                        "key", List.of("id"),
                        "fields", Map.of("order_count", Map.of("count", true)))))));
        Map<String, Object> unfinishedAggregateResult = controller.validate("unfinished", 1, aggregateProposal);
        assertThat(unfinishedAggregateResult).containsEntry("valid", true).containsKey("candidateWizard");
        assertThat(AssistantWizardJson.object(unfinishedAggregateResult.get("candidateWizard")))
                .containsEntry("destinationSourceId", "")
                .doesNotContainKey("destinationOnFullLoad");
    }

    @Test void configuredDestinationRequiresExplicitDestinationOnFullLoadForAggregateProposal() {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        PipelineDraft base = draft();
        store.create(base);
        var artifacts = new PipelineApiTest.FakeArtifactStore();
        artifacts.seed("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\nconfig: {}\n");
        artifacts.seed("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\nconfig: {}\n");
        var schema = new DiscoveredSourceModel("src", "mysql", 1,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders",
                        List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of()))));
        SchemaStore schemaStore = new SchemaStore() {
            public void save(DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
            public Optional<DiscoveredSourceModel> get(String id) { return "src".equals(id) ? Optional.of(schema) : Optional.empty(); }
        };
        var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
        var services = new PipelineApiTest.TestApp();
        var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, schemaStore,
                PlanAdvisories.none(), SchemaDerivation.none());
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(store, services.artifactQueryService(artifacts), audit, apply));
        beans.registerSingleton("schemas", new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore));
        var mapper = JsonMapper.builder().build();
        var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class), null,
                new OpenAiCompatibleClient(), mapper);

        Map<String, Object> proposal = new java.util.LinkedHashMap<>(AssistantWizardJson.view(
                AssistantWizardJson.object(PipelineDraftJson.write(mapper, base).get("wizard"))));
        proposal.put("relations", List.of());
        proposal.put("transforms", List.of(Map.of(
                "id", "totals",
                "name", "aggregate",
                "type", "aggregate",
                "enabled", true,
                "config", Map.of("aggregate", Map.of(
                        "key", List.of("id"),
                        "fields", Map.of("order_count", Map.of("count", true)))))));

        Map<String, Object> rejected = controller.validate("orders", 1, proposal);
        assertThat(rejected).containsEntry("valid", false);
        assertThat(String.valueOf(rejected.get("validation"))).contains("TS0500012");

        proposal.put("destinationOnFullLoad", "do-not-echo-this-policy");
        assertRejectedField(controller.validate("orders", 1, proposal), "destinationOnFullLoad",
                "unsupported-policy", "destinationOnFullLoad must be append, clear, or fail.");
        assertThat(store.get("orders")).contains(base);

        proposal.put("destinationOnFullLoad", "clear");
        Map<String, Object> accepted = controller.validate("orders", 1, proposal);
        assertThat(accepted).containsEntry("valid", true);
        assertThat(AssistantWizardJson.object(accepted.get("candidateWizard")))
                .containsEntry("destinationOnFullLoad", "clear");
    }

    @Test void validatesDestinationMatchFieldsAndCanonicalChildPrimaryKeyWithoutLegacyArrayKey() {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        PipelineDraft base = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.WIZARD, "Orders", null, null,
                new PipelineDraft.Wizard(
                        new PipelineDraft.Root("root", "src", "orders", List.of("id"), List.of()),
                        List.of(),
                        List.of(),
                        new PipelineDraft.Output("atlas", Map.of(
                                "sourceId", "dst", "table", "orders", "writeMode", "upsert",
                                "matchFields", List.of("tenant_id", "order_no"),
                                "matchFieldsByTable", Map.of("orders", List.of("tenant_id", "order_no"))))),
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        store.create(base);
        var artifacts = new PipelineApiTest.FakeArtifactStore();
        artifacts.seed("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\nconfig: {}\n");
        artifacts.seed("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\nconfig: {}\n");
        var ordersTable = new io.tapstate.spi.store.SourceTable("orders",
                List.of(
                        new io.tapstate.spi.store.SourceField("id", "bigint", io.tapstate.core.common.TapstateType.INT64),
                        new io.tapstate.spi.store.SourceField("tenant_id", "varchar", io.tapstate.core.common.TapstateType.STRING),
                        new io.tapstate.spi.store.SourceField("order_no", "varchar", io.tapstate.core.common.TapstateType.STRING)),
                List.of("id"),
                List.of(new io.tapstate.spi.store.SourceIndex("ux_orders_business", List.of("tenant_id", "order_no"), true)),
                null,
                List.of(List.of("tenant_id", "order_no")));
        var itemsTable = new io.tapstate.spi.store.SourceTable("order_items",
                List.of(
                        new io.tapstate.spi.store.SourceField("item_id", "bigint", io.tapstate.core.common.TapstateType.INT64),
                        new io.tapstate.spi.store.SourceField("order_id", "bigint", io.tapstate.core.common.TapstateType.INT64)),
                List.of("item_id"),
                List.of());
        var schema = new DiscoveredSourceModel("src", "mysql", 1,
                new io.tapstate.spi.store.SourceModel(List.of(ordersTable, itemsTable)));
        SchemaStore schemaStore = new SchemaStore() {
            public void save(DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
            public Optional<DiscoveredSourceModel> get(String id) { return "src".equals(id) ? Optional.of(schema) : Optional.empty(); }
        };
        var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
        var services = new PipelineApiTest.TestApp();
        var derivation = new SchemaDerivation() {
            @Override public void derive(String pipelineId) { }

            @Override public void validateMatchFields(io.tapstate.core.model.PipelineResource pipeline,
                    PublishedInputs inputs) {
                var sync = SchemaDerivation.syncTargets(pipeline, inputs.definitions());
                assertThat(sync).hasSize(1);
                io.tapstate.core.dsl.MatchFieldsRules.validateElement(sync.getFirst(), "serve.sync[0]");
            }
        };
        var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, schemaStore,
                PlanAdvisories.none(), derivation);
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(store, services.artifactQueryService(artifacts), audit, apply));
        beans.registerSingleton("schemas", new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore));
        var mapper = JsonMapper.builder().build();
        var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class), null,
                new OpenAiCompatibleClient(), mapper);

        Map<String, Object> proposal = new java.util.LinkedHashMap<>(AssistantWizardJson.view(
                AssistantWizardJson.object(PipelineDraftJson.write(mapper, base).get("wizard"))));
        proposal.remove("destinationMatchFields");
        proposal.remove("destinationMatchFieldsByTable");
        proposal.put("relations", List.of(Map.ofEntries(
                Map.entry("id", "items"), Map.entry("source", "src"), Map.entry("table", "order_items"),
                Map.entry("type", "sub_array"), Map.entry("primaryKey", List.of("item_id")),
                Map.entry("targetField", "items"), Map.entry("key", "order_id"), Map.entry("parentKey", "id"),
                Map.entry("parentTable", "orders"),
                Map.entry("conditions", List.of(Map.of("childKey", "order_id", "parentKey", "id"))),
                Map.entry("transforms", List.of()), Map.entry("children", List.of()))));

        Map<String, Object> preserved = controller.validate("orders", 1, proposal);
        assertThat(preserved).containsEntry("valid", true);
        Map<String, Object> preservedCandidate = AssistantWizardJson.object(preserved.get("candidateWizard"));
        assertThat(preservedCandidate)
                .containsEntry("destinationMatchFields", List.of("tenant_id", "order_no"))
                .containsEntry("destinationMatchFieldsByTable", Map.of("orders", List.of("tenant_id", "order_no")));
        Map<String, Object> preservedRelation = AssistantWizardJson.object(
                AssistantWizardJson.list(preservedCandidate.get("relations")).getFirst());
        assertThat(preservedRelation).containsEntry("primaryKey", List.of("item_id"))
                .containsEntry("arrayKey", List.of());
        String preservedDsl = String.valueOf(AssistantWizardJson.object(preserved.get("diff")).get("after"));
        assertThat(preservedDsl).contains("match_fields:", "tenant_id", "order_no", "item_id")
                .doesNotContain("array_key");

        Map<String, Object> cleared = new java.util.LinkedHashMap<>(proposal);
        cleared.put("destinationMatchFields", List.of());
        cleared.put("destinationMatchFieldsByTable", Map.of());
        Map<String, Object> clearedResult = controller.validate("orders", 1, cleared);
        assertThat(clearedResult).containsEntry("valid", true);
        assertThat(AssistantWizardJson.object(clearedResult.get("candidateWizard")))
                .containsEntry("destinationMatchFields", List.of())
                .containsEntry("destinationMatchFieldsByTable", Map.of());
        assertThat(String.valueOf(AssistantWizardJson.object(clearedResult.get("diff")).get("after")))
                .doesNotContain("match_fields");

        Map<String, Object> flattenProposal = new java.util.LinkedHashMap<>(cleared);
        flattenProposal.put("relations", List.of(Map.ofEntries(
                Map.entry("id", "item_flat"), Map.entry("source", "src"), Map.entry("table", "order_items"),
                Map.entry("type", "flatten"), Map.entry("primaryKey", List.of()),
                Map.entry("targetField", ""), Map.entry("key", "order_id"), Map.entry("parentKey", "id"),
                Map.entry("parentTable", "orders"),
                Map.entry("conditions", List.of(Map.of("childKey", "order_id", "parentKey", "id"))),
                Map.entry("transforms", List.of()), Map.entry("children", List.of()))));
        assertThat(controller.validate("orders", 1, flattenProposal)).containsEntry("valid", true);

        Map<String, Object> invalidFields = new java.util.LinkedHashMap<>(proposal);
        invalidFields.put("destinationMatchFields", "do-not-echo-this-input");
        assertRejectedField(controller.validate("orders", 1, invalidFields), "destinationMatchFields",
                "expected-array", "destinationMatchFields must be an array.");
        invalidFields.remove("destinationMatchFields");
        invalidFields.put("destinationMatchFieldsByTable", Map.of("do-not-echo-table", List.of()));
        assertRejectedField(controller.validate("orders", 1, invalidFields), "destinationMatchFieldsByTable",
                "empty-array", "destinationMatchFieldsByTable must contain a nonempty match field array per table.");
        assertThat(store.get("orders")).contains(base);

        Map<String, Object> invalidMode = new java.util.LinkedHashMap<>(proposal);
        invalidMode.put("destinationWriteMode", "append");
        invalidMode.put("destinationMatchFields", List.of("tenant_id", "order_no"));
        assertThat(controller.validate("orders", 1, invalidMode)).containsEntry("valid", false);
    }

    private static void assertRejectedField(Map<String, Object> result, String path, String reasonId, String reason) {
        assertThat(result).containsEntry("valid", false).doesNotContainKey("candidateWizard");
        List<?> diagnostics = AssistantWizardJson.list(AssistantWizardJson.object(result.get("validation")).get("diagnostics"));
        assertThat(diagnostics).hasSize(2);
        Map<String, Object> first = AssistantWizardJson.object(diagnostics.getFirst());
        assertThat(first).containsEntry("code", ControlError.AI_INVALID_PROPOSAL.code())
                .containsEntry("params", Map.of())
                .containsKey("message");
        Map<String, Object> second = AssistantWizardJson.object(diagnostics.get(1));
        assertThat(second).containsEntry("code", ControlError.MALFORMED_REQUEST.code())
                .containsEntry("params", Map.of("reason", reason))
                .containsEntry("path", path)
                .containsEntry("reasonId", reasonId);
        assertThat(AssistantWizardJson.text(second.get("message"))).contains(reason);
        assertThat(AssistantWizardJson.text(second.get("solution"))).isNotBlank();
        assertThat(result.toString()).doesNotContain("do-not-echo");
    }

    @Test void preservesRollupRelationWithLegacyArrayKeyAndTrackKeyChangesAcrossUnrelatedFilterEdit() {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        PipelineDraft base = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.WIZARD, "Orders", null, null,
                new PipelineDraft.Wizard(
                        new PipelineDraft.Root("root", "src", "orders", List.of("id"), List.of()),
                        List.of(new PipelineDraft.Related("item_stats", "root", "src", "order_items",
                                new PipelineDraft.Relation(
                                        List.of(new PipelineDraft.FieldPair("order_id", "id")),
                                        PipelineDraft.Shape.ROLLUP,
                                        null,
                                        List.of(),
                                        List.of("item_id"),
                                        Map.of("item_count", Map.of("count", true)),
                                        Boolean.FALSE),
                                List.of())),
                        List.of(),
                        new PipelineDraft.Output("atlas", Map.of(
                                "sourceId", "dst", "table", "orders", "writeMode", "upsert"))),
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        store.create(base);
        var artifacts = new PipelineApiTest.FakeArtifactStore();
        artifacts.seed("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\nconfig: {}\n");
        artifacts.seed("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\nconfig: {}\n");
        var ordersTable = new io.tapstate.spi.store.SourceTable("orders",
                List.of(new io.tapstate.spi.store.SourceField("id", "bigint", io.tapstate.core.common.TapstateType.INT64)),
                List.of("id"), List.of());
        var itemsTable = new io.tapstate.spi.store.SourceTable("order_items",
                List.of(
                        new io.tapstate.spi.store.SourceField("item_id", "bigint", io.tapstate.core.common.TapstateType.INT64),
                        new io.tapstate.spi.store.SourceField("order_id", "bigint", io.tapstate.core.common.TapstateType.INT64)),
                List.of("item_id"), List.of());
        var schema = new DiscoveredSourceModel("src", "mysql", 1,
                new io.tapstate.spi.store.SourceModel(List.of(ordersTable, itemsTable)));
        SchemaStore schemaStore = discoveredSchema(schema);
        var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
        var services = new PipelineApiTest.TestApp();
        var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, schemaStore,
                PlanAdvisories.none(), SchemaDerivation.none());
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(store, services.artifactQueryService(artifacts), audit, apply));
        beans.registerSingleton("schemas", new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore));
        var mapper = JsonMapper.builder().build();
        var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class), null,
                new OpenAiCompatibleClient(), mapper);

        Map<String, Object> proposal = new java.util.LinkedHashMap<>(AssistantWizardJson.view(
                AssistantWizardJson.object(PipelineDraftJson.write(mapper, base).get("wizard"))));
        Map<String, Object> root = new java.util.LinkedHashMap<>(AssistantWizardJson.object(proposal.get("root")));
        root.put("transforms", List.of(Map.of(
                "id", "positive-orders", "name", "filter", "type", "filter", "enabled", true,
                "config", Map.of("filter", Map.of("expr", "after.id > 0")))));
        proposal.put("root", root);

        var authorized = controller.authorizedContext(base, List.of(), Map.of(), Map.of());
        assertThat(controller.validateAuthorized(base, proposal, authorized, java.util.Locale.ROOT))
                .containsEntry("valid", true);
        Map<String, Object> result = controller.validate("orders", 1, proposal);
        assertThat(result).containsEntry("valid", true);
        Map<String, Object> candidateRelation = AssistantWizardJson.object(
                AssistantWizardJson.list(AssistantWizardJson.object(result.get("candidateWizard")).get("relations"))
                        .getFirst());
        assertThat(candidateRelation)
                .containsEntry("type", "sub_rollup")
                .containsEntry("primaryKey", List.of())
                .containsEntry("arrayKey", List.of("item_id"))
                .containsEntry("trackKeyChanges", false);
        String afterDsl = String.valueOf(AssistantWizardJson.object(result.get("diff")).get("after"));
        assertThat(afterDsl)
                .contains("as: rollup", "arrayKey: [item_id]", "item_count:", "trackKeyChanges: false", "after.id > 0");
    }

    @Test void preservesLegacyArrayKeyWhenProposalOmitsArrayKeyOnExistingArrayRelations() {
        for (List<String> relationKey : List.of(List.of("order_id"), List.<String>of())) {
            var store = new PipelineApiTest.FakePipelineDraftStore();
            PipelineDraft base = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.WIZARD, "Orders", null, null,
                    new PipelineDraft.Wizard(
                            new PipelineDraft.Root("root", "src", "orders", List.of("id"), List.of()),
                            List.of(new PipelineDraft.Related("items", "root", "src", "order_items",
                                    new PipelineDraft.Relation(
                                            List.of(new PipelineDraft.FieldPair("order_id", "id")),
                                            PipelineDraft.Shape.ARRAY,
                                            "items",
                                            relationKey,
                                            List.of("item_id")),
                                    List.of())),
                            List.of(),
                            new PipelineDraft.Output("atlas", Map.of(
                                    "sourceId", "dst", "table", "orders", "writeMode", "upsert"))),
                    null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
            store.create(base);
            var artifacts = new PipelineApiTest.FakeArtifactStore();
            artifacts.seed("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\nconfig: {}\n");
            artifacts.seed("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\nconfig: {}\n");
            var ordersTable = new io.tapstate.spi.store.SourceTable("orders",
                    List.of(new io.tapstate.spi.store.SourceField("id", "bigint", io.tapstate.core.common.TapstateType.INT64)),
                    List.of("id"), List.of());
            var itemsTable = new io.tapstate.spi.store.SourceTable("order_items",
                    List.of(
                            new io.tapstate.spi.store.SourceField("item_id", "bigint", io.tapstate.core.common.TapstateType.INT64),
                            new io.tapstate.spi.store.SourceField("order_id", "bigint", io.tapstate.core.common.TapstateType.INT64)),
                    List.of("item_id"), List.of());
            var schema = new DiscoveredSourceModel("src", "mysql", 1,
                    new io.tapstate.spi.store.SourceModel(List.of(ordersTable, itemsTable)));
            SchemaStore schemaStore = new SchemaStore() {
                public void save(DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
                public Optional<DiscoveredSourceModel> get(String id) { return "src".equals(id) ? Optional.of(schema) : Optional.empty(); }
            };
            var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
            var services = new PipelineApiTest.TestApp();
            var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, schemaStore,
                    PlanAdvisories.none(), SchemaDerivation.none());
            var beans = new DefaultListableBeanFactory();
            beans.registerSingleton("drafts", new PipelineDraftService(store, services.artifactQueryService(artifacts), audit, apply));
            beans.registerSingleton("schemas", new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore));
            var mapper = JsonMapper.builder().build();
            var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                    beans.getBeanProvider(io.tapstate.control.core.SourceProjectionService.class),
                    beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class), null,
                    new OpenAiCompatibleClient(), mapper);

            Map<String, Object> proposal = new java.util.LinkedHashMap<>(AssistantWizardJson.view(
                    AssistantWizardJson.object(PipelineDraftJson.write(mapper, base).get("wizard"))));
            Map<String, Object> itemView = new java.util.LinkedHashMap<>(AssistantWizardJson.object(
                    AssistantWizardJson.list(proposal.get("relations")).getFirst()));
            itemView.remove("arrayKey");
            proposal.put("relations", List.of(itemView));
            proposal.put("destinationTable", "orders_copy");

            Map<String, Object> result = controller.validate("orders", 1, proposal);
            assertThat(result).as("relationKey=%s", relationKey).containsEntry("valid", true);
            Map<String, Object> candidateRelation = AssistantWizardJson.object(
                    AssistantWizardJson.list(AssistantWizardJson.object(result.get("candidateWizard")).get("relations"))
                            .getFirst());
            assertThat(candidateRelation).containsEntry("arrayKey", List.of("item_id"));
            assertThat(String.valueOf(AssistantWizardJson.object(result.get("diff")).get("after")))
                    .contains("arrayKey: [item_id]", "orders_copy");

            if (!relationKey.isEmpty()) {
                Map<String, Object> clearedItem = new java.util.LinkedHashMap<>(itemView);
                clearedItem.put("arrayKey", List.of());
                Map<String, Object> clearedProposal = new java.util.LinkedHashMap<>(proposal);
                clearedProposal.put("relations", List.of(clearedItem));
                Map<String, Object> clearedResult = controller.validate("orders", 1, clearedProposal);
                assertThat(clearedResult).containsEntry("valid", true);
                assertThat(String.valueOf(AssistantWizardJson.object(clearedResult.get("diff")).get("after")))
                        .doesNotContain("arrayKey");
                Map<String, Object> revalidated = controller.validate("orders", 1,
                        AssistantWizardJson.object(clearedResult.get("candidateWizard")));
                assertThat(revalidated).containsEntry("valid", true);
                assertThat(String.valueOf(AssistantWizardJson.object(revalidated.get("diff")).get("after")))
                        .doesNotContain("arrayKey");
            }
        }
    }
    @Test void unfinishedDestinationStillAllowsAFilterProposalWithoutSaving() {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        var configured = draft();
        var unfinished = new PipelineDraft(configured.pipelineId(), configured.schemaVersion(), configured.revision(),
                configured.mode(), configured.name(), configured.description(), configured.graph(),
                new PipelineDraft.Wizard(configured.wizard().root(), configured.wizard().related(),
                        configured.wizard().transforms(), new PipelineDraft.Output("atlas",
                                Map.of("sourceId", "", "table", "", "writeMode", "upsert"))),
                configured.baseArtifactHash(), configured.publishedDraftRevision(), configured.publishedArtifactHash(),
                configured.createdAt(), configured.updatedAt(), configured.updatedBy());
        store.create(unfinished);
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(store));
        var mapper = JsonMapper.builder().build();
        var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class), null,
                new OpenAiCompatibleClient(), mapper);
        Map<String, Object> view = AssistantWizardJson.view(AssistantWizardJson.object(
                PipelineDraftJson.write(mapper, unfinished).get("wizard")));
        Map<String, Object> root = new java.util.LinkedHashMap<>(AssistantWizardJson.object(view.get("root")));
        root.put("transforms", List.of(Map.of("id", "assistant-filter", "name", "filter", "type", "filter",
                "enabled", true, "config", Map.of("filter", Map.of("expr", "after.User == 'root'")))));
        view.put("root", root);
        var input = new java.util.LinkedHashMap<>(PipelineDraftJson.write(mapper, unfinished));
        input.put("wizard", AssistantWizardJson.wire(view, AssistantWizardJson.object(input.get("wizard"))));
        assertThat(new PipelineDraftService(store).previewCandidate("orders", PipelineDraftJson.read(mapper,
                input, "orders", 1, unfinished.updatedBy())).serve()).isNull();

        Map<String, Object> invalidView = AssistantWizardJson.view(AssistantWizardJson.object(
                PipelineDraftJson.write(mapper, unfinished).get("wizard")));
        Map<String, Object> invalidRoot = new java.util.LinkedHashMap<>(AssistantWizardJson.object(invalidView.get("root")));
        invalidRoot.put("transforms", List.of(Map.of("id", "assistant-filter", "name", "filter", "type", "filter",
                "enabled", true, "config", Map.of("filter", Map.of("expr", "after.User ==")))));
        invalidView.put("root", invalidRoot);
        var invalidInput = new java.util.LinkedHashMap<>(PipelineDraftJson.write(mapper, unfinished));
        invalidInput.put("wizard", AssistantWizardJson.wire(invalidView,
                AssistantWizardJson.object(invalidInput.get("wizard"))));
        assertThatThrownBy(() -> new PipelineDraftService(store).previewCandidate("orders", PipelineDraftJson.read(mapper,
                invalidInput, "orders", 1, unfinished.updatedBy())))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(PipelineDraftError.INVALID));
        assertThat(store.get("orders")).contains(unfinished);
    }

    private static SchemaStore discoveredSchema(DiscoveredSourceModel schema) {
        return new SchemaStore() {
            public void save(DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
            public Optional<DiscoveredSourceModel> get(String id) {
                return schema.connectionId().equals(id) ? Optional.of(schema) : Optional.empty();
            }
            public Optional<DiscoveredSourceModel> getForConfiguration(String id, String configurationHash) {
                return get(id);
            }
        };
    }

    private static PipelineAssistantController schemaController(PipelineApiTest.FakePipelineDraftStore store,
            List<io.tapstate.spi.store.SourceTable> tables, AiProviderClient fake) {
        var artifacts = new PipelineApiTest.FakeArtifactStore();
        artifacts.seed("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\nconfig: {}\n");
        artifacts.seed("version: tapstate/v1\nkind: source\nid: dst\nconnector: mongodb\nconfig: {}\n");
        var schema = new DiscoveredSourceModel("src", "mysql", 1, new io.tapstate.spi.store.SourceModel(tables));
        SchemaStore schemaStore = discoveredSchema(schema);
        var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
        var services = new PipelineApiTest.TestApp();
        var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, schemaStore,
                PlanAdvisories.none(), SchemaDerivation.none());
        var sources = new SourceProjectionService(apply,
                services.artifactQueryService(artifacts), services.artifactMutationService(artifacts, audit),
                new SourceRepresentation(TapstateCatalog::load));
        var schemas = new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore);
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(store, services.artifactQueryService(artifacts), audit, apply));
        beans.registerSingleton("sources", sources);
        beans.registerSingleton("schemas", schemas);
        return new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class),
                providerController(fake), fake, JsonMapper.builder().build());
    }

    @Test void blankDesignCanNarrowAWideOptionalSchemaBeforeGeneration() {
        var blank = new PipelineDraft("blank", 1, 1, PipelineDraft.Mode.WIZARD, "Blank", null, null,
                new PipelineDraft.Wizard(null, List.of(), List.of(), draft().wizard().output()),
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        var store = new PipelineApiTest.FakePipelineDraftStore();
        store.create(blank);
        var fields = java.util.stream.IntStream.range(0, 1600).mapToObj(i ->
                new io.tapstate.spi.store.SourceField("history_" + "x".repeat(50) + i, "string")).toList();
        var tables = List.of(
                new io.tapstate.spi.store.SourceTable("archive", fields, List.of(), List.of()),
                new io.tapstate.spi.store.SourceTable("orders", List.of(
                        new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of()));
        var controller = schemaController(store, tables, org.mockito.Mockito.mock(AiProviderClient.class));
        var pending = controller.authorizedContext(blank, List.of(), Map.of(), Map.of());
        assertThat(pending).containsEntry("scopeSelectionRequired", true)
                .containsEntry("proposalEnabled", false).containsEntry("sources", List.of())
                .doesNotContainKey("schemaUnavailable");
        assertThat(io.tapstate.core.common.JsonWriter.write(pending.get("availableSources")))
                .contains("orders", "archive").doesNotContain("history_");

        var orders = new io.tapstate.control.core.ConversationState.Reference("src", "orders");
        var selected = controller.authorizedContext(blank, List.of(), Map.of(), Map.of(), List.of(orders));
        assertThat(selected).containsEntry("proposalEnabled", true).doesNotContainKey("scopeSelectionRequired");
        assertThat(io.tapstate.core.common.JsonWriter.write(selected.get("sources")))
                .contains("orders", "integer").doesNotContain("archive");
        var archive = new io.tapstate.control.core.ConversationState.Reference("src", "archive");
        assertThatThrownBy(() -> controller.authorizedContext(blank, List.of(), Map.of(), Map.of(), List.of(archive)))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(ControlError.AI_CONTEXT_TOO_LARGE));
        assertThat(store.get("blank")).contains(blank);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "false,125000,true", "true,115000,true", "true,50000,true", "true,115000,false"
    })
    void oversizedDiscoveredSchemaIsOmittedFromProviderContext(boolean managed, int fieldLength,
            boolean oversizedSelectedTable) throws Exception {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        PipelineDraft base = draft(); store.create(base);
        String oversizedField = "field_" + (fieldLength == 50_000 ? "\u4e2d" : "x").repeat(fieldLength);
        String prompt = managed ? "Explain this schema. " + "x".repeat(23_000) : "How do I start?";
        var largeTable = new io.tapstate.spi.store.SourceTable(oversizedSelectedTable ? "orders" : "archive",
                List.of(new io.tapstate.spi.store.SourceField(oversizedField, "string")), List.of(), List.of());
        var tables = oversizedSelectedTable ? List.of(largeTable) : List.of(largeTable,
                new io.tapstate.spi.store.SourceTable("orders",
                        List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of(), List.of()));
        var bedrock = io.tapstate.control.core.ManagedAiProvider.bedrock("ap-southeast-1",
                "global.moonshotai.kimi-k3", 30, (request, uri, json) -> {
                    throw new AssertionError("measuring the request must not sign it");
                });
        AtomicReference<Map<String, Object>> sentContext = new AtomicReference<>();
        AiProviderClient fake = new AiProviderClient() {
            public void check(AiProviderSettings ignored) { }
            public boolean proposalRequestFits(AiProviderSettings settings, List<Map<String, String>> messages,
                    Map<String, Object> context) {
                return !managed || bedrock.client().proposalRequestFits(bedrock.settings(), messages, context);
            }
            public Optional<Map<String, Object>> propose(AiProviderSettings settings, List<Map<String, String>> messages,
                    Map<String, Object> context, java.util.function.Consumer<String> text) {
                assertThat(proposalRequestFits(settings, messages, context)).as("upstream request fits").isTrue();
                if (managed) assertThat(messages).containsExactly(Map.of("role", "user", "content", prompt));
                sentContext.set(context);
                text.accept("Choose a smaller schema selection to generate a proposal.");
                return Optional.empty();
            }
        };
        var controller = schemaController(store, tables, fake);
        var response = controller.assistant("orders", Map.of("revision", 1,
                "messages", List.of(Map.of("role", "user", "text", prompt))),
                new MockHttpServletRequest("POST", "/pipelines/orders/draft:assistant"), new org.springframework.mock.web.MockHttpServletResponse());
        var output = new ByteArrayOutputStream(); response.getBody().writeTo(output);

        assertThat(sentContext.get()).containsEntry("proposalEnabled", !oversizedSelectedTable);
        if (oversizedSelectedTable) {
            assertThat(sentContext.get()).containsEntry("sources", List.of())
                    .containsEntry("schemaUnavailable", "selected schema is too large to include");
        } else {
            assertThat(sentContext.get()).doesNotContainKeys("schemaUnavailable", "scopeSelectionRequired");
            assertThat(io.tapstate.core.common.JsonWriter.write(sentContext.get().get("sources")))
                    .contains("orders").doesNotContain("archive", "field_");
        }
        assertThat(output.toString(StandardCharsets.UTF_8)).contains("Choose a smaller schema selection")
                .doesNotContain("data-proposal", oversizedField);
        assertThat(store.get("orders")).contains(base);
    }
    @Test void focusProjectsOnlyKnownBuilderContextAndNeverArbitraryData() {
        assertThat(PipelineAssistantController.focus(draft(), Map.of("kind", "root", "nodeId", "root", "rows", List.of("private-row"))))
                .containsExactlyInAnyOrderEntriesOf(Map.of("kind", "root", "nodeId", "root"));
        assertThat(PipelineAssistantController.focus(draft(), Map.of("kind", "transforms", "nodeId", "doc_process")))
                .containsExactlyInAnyOrderEntriesOf(Map.of("kind", "transforms", "nodeId", "doc_process"));
        assertThat(PipelineAssistantController.focus(draft(), Map.of("kind", "root", "nodeId", "x".repeat(201))))
                .isEmpty();
        PipelineDraft related = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.WIZARD, "Orders", null, null,
                new PipelineDraft.Wizard(draft().wizard().root(), List.of(new PipelineDraft.Related("items", "root",
                        "src", "items", new PipelineDraft.Relation(List.of(), PipelineDraft.Shape.ARRAY,
                                "items", List.of("id"), List.of("id")), List.of())), List.of(), draft().wizard().output()),
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        assertThat(PipelineAssistantController.focus(related, Map.of("kind", "relation", "nodeId", "items")))
                .containsExactlyInAnyOrderEntriesOf(Map.of("kind", "relation", "nodeId", "items"));
        assertThat(PipelineAssistantController.focus(draft(), Map.of("kind", "arbitrary", "nodeId", "secret"))).isEmpty();
        assertThat(PipelineAssistantController.focus(draft(), "root")).isEmpty();
    }

    @Test void assistantOverloadReturnsACodedStreamAndReleasesEveryCapacityPermit() throws Exception {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        PipelineDraft blank = new PipelineDraft("blank", 1, 1, PipelineDraft.Mode.WIZARD, "Blank", null, null,
                new PipelineDraft.Wizard(null, List.of(), List.of(), new PipelineDraft.Output("atlas",
                        Map.of("sourceId", "", "table", "", "writeMode", "upsert"))),
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        store.create(blank);
        var artifacts = new PipelineApiTest.FakeArtifactStore();
        artifacts.seed("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\nconfig: {}\n");
        AtomicInteger schemaReads = new AtomicInteger();
        var schema = new DiscoveredSourceModel("src", "mysql", 1,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders",
                        List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of()))));
        SchemaStore schemaStore = new SchemaStore() {
            public void save(DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
            public Optional<DiscoveredSourceModel> get(String id) {
                schemaReads.incrementAndGet();
                return Optional.of(schema);
            }
        };
        var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
        var services = new PipelineApiTest.TestApp();
        var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, schemaStore,
                PlanAdvisories.none(), SchemaDerivation.none());
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(store));
        beans.registerSingleton("sources", new SourceProjectionService(apply,
                services.artifactQueryService(artifacts), services.artifactMutationService(artifacts, audit),
                new SourceRepresentation(TapstateCatalog::load)));
        beans.registerSingleton("schemas", new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore));
        AiProviderClient fake = new AiProviderClient() {
            public void check(AiProviderSettings ignored) { }
            public Optional<Map<String, Object>> propose(AiProviderSettings settings, List<Map<String, String>> messages,
                    Map<String, Object> context, java.util.function.Consumer<String> text) {
                text.accept("The Builder is ready for a supported Source.");
                return Optional.empty();
            }
        };
        PipelineAssistantController controller = new PipelineAssistantController(
                beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class), providerController(fake),
                fake, JsonMapper.builder().build());
        assertThat(schemaReads).hasValue(0);
        var capacityField = PipelineAssistantController.class.getDeclaredField("CAPACITY");
        capacityField.setAccessible(true);
        java.util.concurrent.Semaphore capacity = (java.util.concurrent.Semaphore) capacityField.get(null);
        assertThat(capacity.tryAcquire(4)).isTrue();
        try {
            MockHttpServletRequest request = new MockHttpServletRequest("POST", "/pipelines/blank/draft:assistant");
            var response = controller.assistant("blank", Map.of("revision", 1,
                    "messages", List.of(Map.of("role", "user", "text", "How do I start?"))), request, new org.springframework.mock.web.MockHttpServletResponse());
            assertThat(schemaReads).hasValue(0);
            var output = new ByteArrayOutputStream();
            response.getBody().writeTo(output);
            String stream = output.toString(StandardCharsets.UTF_8);
            assertThat(stream).contains(ControlError.AI_OVERLOADED.code(), "\"finishReason\":\"error\"", "[DONE]")
                    .doesNotContain("data-proposal");
            var mapper = JsonMapper.builder().build();
            var frames = stream.lines().filter(line -> line.startsWith("data: {")).map(line ->
                    mapper.readTree(line.substring(6))).toList();
            assertThat(frames).hasSize(3);
            assertThat(frames.getFirst().path("type").asText()).isEqualTo("data-status");
            var failure = frames.getFirst().path("data");
            var rendered = io.tapstate.messages.MessageCatalog.bundled().render(ControlError.AI_OVERLOADED,
                    Map.of(), java.util.Locale.ENGLISH);
            assertThat(failure.path("code").asText()).isEqualTo(ControlError.AI_OVERLOADED.code());
            assertThat(failure.path("params").isObject()).isTrue();
            assertThat(failure.path("message").asText()).isEqualTo(rendered.message());
            assertThat(failure.path("solution").asText()).isEqualTo(rendered.solution());
            assertThat(frames.get(1).path("errorText").asText()).isEqualTo(ControlError.AI_OVERLOADED.code());
            assertThat(frames.getLast().path("finishReason").asText()).isEqualTo("error");
            assertThat(schemaReads).hasValue(0);
            assertThat(capacity.availablePermits()).isZero();
        } finally {
            capacity.release(4);
        }

        for (int attempt = 0; attempt < 2; attempt++) {
            var response = controller.assistant("blank", Map.of("revision", 1,
                    "messages", List.of(Map.of("role", "user", "text", "How do I start?"))),
                    new MockHttpServletRequest("POST", "/pipelines/blank/draft:assistant"), new org.springframework.mock.web.MockHttpServletResponse());
            response.getBody().writeTo(new ByteArrayOutputStream());
            assertThat(capacity.availablePermits()).isEqualTo(4);
        }
    }
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
            "AI_MANAGED_PROVIDER_AUTH_FAILED,en", "AI_MANAGED_PROVIDER_AUTH_FAILED,zh-CN",
            "AI_MANAGED_PROVIDER_AUTH_FAILED,zh-TW", "AI_MANAGED_PROVIDER_INPUT_LIMIT,en",
            "AI_MANAGED_PROVIDER_INPUT_LIMIT,zh-CN", "AI_MANAGED_PROVIDER_INPUT_LIMIT,zh-TW"})
    void streamFailuresUseTheHttpErrorProjection(ControlError code, String language) throws Exception {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        store.create(draft());
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(store));
        var checks = new AtomicInteger();
        var failure = new TapstateException(code, Map.of(), new IllegalStateException("private-provider-detail"));
        var client = new OpenAiCompatibleClient();
        var providers = providerController(client, () -> {
            if (checks.incrementAndGet() > 1) throw failure;
        });
        var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class), providers,
                client, JsonMapper.builder().build());
        var request = new MockHttpServletRequest("POST", "/pipelines/orders/draft:assistant");
        request.addHeader("Accept-Language", language);
        var output = new ByteArrayOutputStream();
        controller.assistant("orders", Map.of("revision", 1, "messages",
                List.of(Map.of("role", "user", "text", "Explain the pipeline"))), request,
                new MockHttpServletResponse()).getBody().writeTo(output);
        String wire = output.toString(StandardCharsets.UTF_8);
        var mapper = JsonMapper.builder().build();
        var status = wire.lines().filter(line -> line.startsWith("data: {")).map(line ->
                mapper.readTree(line.substring(6))).filter(frame -> "data-status".equals(frame.path("type").asText()))
                .findFirst().orElseThrow().path("data");
        var expected = io.tapstate.messages.MessageCatalog.bundled().render(code, Map.of(),
                java.util.Locale.forLanguageTag(language));
        assertThat(status.path("code").asText()).isEqualTo(code.code());
        assertThat(status.path("params").isObject()).isTrue();
        assertThat(status.path("message").asText()).isEqualTo(expected.message());
        assertThat(status.path("solution").asText()).isEqualTo(expected.solution()).isNotBlank();
        assertThat(wire).contains("\"errorText\":\"" + code.code() + "\"", "[DONE]")
                .doesNotContain("private-provider-detail");
        assertThat(checks).hasValue(2);
        String directory = System.getProperty("tapstate.assistant.failure-stream-dir");
        if (directory != null) {
            var path = Path.of(directory);
            Files.createDirectories(path);
            Files.writeString(path.resolve(code.code() + "-" + language + ".sse"), wire, StandardCharsets.UTF_8);
        }
    }

    @Test void missingDraftCannotProduceAProposal() {
        var controller = controller(new PipelineDraftService(new PipelineApiTest.FakePipelineDraftStore()));
        assertThatThrownBy(() -> controller.validate("orders", 1, Map.of()))
                .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(PipelineDraftError.NOT_FOUND));
    }

    @Test void wizardCompilerFailuresReturnSafeLocalizedDiagnosticsAndPathWithoutLeakingRawValues() throws Exception {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        PipelineDraft base = new PipelineDraft("p1", 1, 2, PipelineDraft.Mode.WIZARD, "P1", null, null,
                new PipelineDraft.Wizard(null, List.of(), List.of(),
                        new PipelineDraft.Output("atlas", Map.of("sourceId", "atlas-store", "table", "", "writeMode", "upsert"))),
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        store.create(base);
        var artifacts = new PipelineApiTest.FakeArtifactStore();
        artifacts.seed("version: tapstate/v1\nkind: source\nid: mysql\nconnector: mysql\nmode: cdc\nconfig: {}\n");
        artifacts.seed("version: tapstate/v1\nkind: source\nid: atlas-store\nconnector: mongodb\nconfig: {}\n");
        var userTable = new io.tapstate.spi.store.SourceTable("user",
                List.of(new io.tapstate.spi.store.SourceField("Host", "varchar"),
                        new io.tapstate.spi.store.SourceField("User", "varchar")),
                List.of("Host", "User"), List.of());
        var dbTable = new io.tapstate.spi.store.SourceTable("db",
                List.of(new io.tapstate.spi.store.SourceField("Host", "varchar"),
                        new io.tapstate.spi.store.SourceField("Db", "varchar"),
                        new io.tapstate.spi.store.SourceField("User", "varchar")),
                List.of("Host", "Db", "User"), List.of());
        var tablesPriv = new io.tapstate.spi.store.SourceTable("tables_priv",
                List.of(new io.tapstate.spi.store.SourceField("Host", "varchar"),
                        new io.tapstate.spi.store.SourceField("Db", "varchar"),
                        new io.tapstate.spi.store.SourceField("User", "varchar"),
                        new io.tapstate.spi.store.SourceField("Table_name", "varchar")),
                List.of("Host", "User", "Db", "Table_name"), List.of());
        var schema = new DiscoveredSourceModel("mysql", "mysql", 1,
                new io.tapstate.spi.store.SourceModel(List.of(userTable, dbTable, tablesPriv)));
        SchemaStore schemaStore = new SchemaStore() {
            public void save(DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
            public Optional<DiscoveredSourceModel> get(String id) { return "mysql".equals(id) ? Optional.of(schema) : Optional.empty(); }
        };
        var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
        var services = new PipelineApiTest.TestApp();
        var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, schemaStore,
                PlanAdvisories.none(), SchemaDerivation.none());
        var mapper = JsonMapper.builder().build();
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(store,
                services.artifactQueryService(artifacts), audit, apply));
        beans.registerSingleton("sources", new SourceProjectionService(apply,
                services.artifactQueryService(artifacts), services.artifactMutationService(artifacts, audit),
                new SourceRepresentation(TapstateCatalog::load)));
        beans.registerSingleton("schemas", new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore));

        Map<String, Object> missingTargetFieldRelation = Map.ofEntries(
                Map.entry("id", "rel-tables-priv"), Map.entry("source", "mysql"), Map.entry("table", "tables_priv"),
                Map.entry("type", "sub_array"), Map.entry("primaryKey", List.of("Host", "User", "Db", "Table_name")),
                Map.entry("targetField", ""),
                Map.entry("conditions", List.of(
                        Map.of("childKey", "Host", "parentKey", "Host"),
                        Map.of("childKey", "User", "parentKey", "User"),
                        Map.of("childKey", "Db", "parentKey", "Db"))),
                Map.entry("transforms", List.of()), Map.entry("children", List.of()));
        Map<String, Object> dbRelation = Map.ofEntries(
                Map.entry("id", "rel-db"), Map.entry("source", "mysql"), Map.entry("table", "db"),
                Map.entry("type", "sub_array"), Map.entry("primaryKey", List.of("Host", "Db", "User")),
                Map.entry("targetField", "databases"),
                Map.entry("conditions", List.of(
                        Map.of("childKey", "Host", "parentKey", "Host"),
                        Map.of("childKey", "User", "parentKey", "User"))),
                Map.entry("transforms", List.of()), Map.entry("children", List.of(missingTargetFieldRelation)));
        Map<String, Object> invalidCandidate = Map.of(
                "root", Map.of("source", "mysql", "table", "user", "keys", List.of("Host", "User"),
                        "columns", List.of(), "transforms", List.of()),
                "relations", List.of(dbRelation),
                "transforms", List.of(),
                "destinationSourceId", "atlas-store",
                "destinationTable", "user_permissions",
                "destinationWriteMode", "upsert");

        AiProviderClient stub = new AiProviderClient() {
            public void check(AiProviderSettings settings) { }
            public Optional<Map<String, Object>> propose(AiProviderSettings settings, List<Map<String, String>> messages,
                    Map<String, Object> context, java.util.function.Consumer<String> text) {
                return Optional.of(invalidCandidate);
            }
        };
        var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class),
                providerController(stub), stub, mapper);

        var request = new MockHttpServletRequest("POST", "/pipelines/p1/draft:assistant");
        request.addHeader("Accept-Language", "zh-CN");
        var sseOut = new ByteArrayOutputStream();
        controller.assistant("p1", Map.of("revision", 2, "messages",
                List.of(Map.of("role", "user", "text", "Add tables_priv under db"))), request,
                new MockHttpServletResponse()).getBody().writeTo(sseOut);
        String wire = sseOut.toString(StandardCharsets.UTF_8);
        var needsInput = wire.lines().filter(l -> l.startsWith("data: {"))
                .map(l -> mapper.readTree(l.substring(6)))
                .filter(f -> "data-status".equals(f.path("type").asText())
                        && "needs-input".equals(f.path("data").path("state").asText()))
                .findFirst().orElseThrow().path("data");
        assertThat(needsInput.path("code").asText()).isEqualTo(PipelineDraftError.INVALID.code());
        assertThat(needsInput.path("message").asText()).contains("targetField");
        assertThat(needsInput.path("solution").asText()).isNotBlank();
        var diag = needsInput.path("diagnostics").get(0);
        assertThat(diag.path("code").asText()).isEqualTo(PipelineDraftError.INVALID.code());
        assertThat(diag.path("path").asText()).isEqualTo("relations[0].children[0].targetField");
        assertThat(diag.path("reasonId").asText()).isEqualTo("missing-target-field");
        assertThat(diag.path("params").path("reason").asText()).contains("targetField");
        assertThat(diag.path("message").asText()).contains("targetField");
        assertThat(diag.path("solution").asText()).isNotBlank();
        assertThat(wire).doesNotContain("data-proposal");

        Map<String, Object> duplicateIdCandidate = new java.util.LinkedHashMap<>(invalidCandidate);
        duplicateIdCandidate.put("relations", List.of(
                Map.ofEntries(Map.entry("id", "secret-dup-id"), Map.entry("source", "mysql"), Map.entry("table", "db"),
                        Map.entry("type", "sub_array"), Map.entry("primaryKey", List.of("Host", "Db", "User")),
                        Map.entry("targetField", "databases"),
                        Map.entry("conditions", List.of(Map.of("childKey", "Host", "parentKey", "Host"))),
                        Map.entry("transforms", List.of()), Map.entry("children", List.of())),
                Map.ofEntries(Map.entry("id", "secret-dup-id"), Map.entry("source", "mysql"), Map.entry("table", "tables_priv"),
                        Map.entry("type", "sub_array"), Map.entry("primaryKey", List.of("Host", "User", "Db", "Table_name")),
                        Map.entry("targetField", "tables"),
                        Map.entry("conditions", List.of(Map.of("childKey", "Host", "parentKey", "Host"))),
                        Map.entry("transforms", List.of()), Map.entry("children", List.of()))));
        var dupResult = controller.validate("p1", 2, duplicateIdCandidate);
        assertThat(dupResult).containsEntry("valid", false);
        assertThat(dupResult.toString()).doesNotContain("secret-dup-id");
        Map<String, Object> dupDiag = AssistantWizardJson.object(
                AssistantWizardJson.list(AssistantWizardJson.object(dupResult.get("validation")).get("diagnostics")).getFirst());
        assertThat(dupDiag).containsEntry("code", PipelineDraftError.INVALID.code())
                .containsEntry("reasonId", "duplicate-relation-id");
        assertThat(AssistantWizardJson.object(dupDiag.get("params")).get("reason").toString()).contains("unique");
    }

    @Test void workingWizardAndLastValidationDiagnosticsAreValidatedScopedAndOrderedAfterSources() throws Exception {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        PipelineDraft base = new PipelineDraft("p1", 1, 2, PipelineDraft.Mode.WIZARD, "P1", null, null,
                new PipelineDraft.Wizard(null, List.of(), List.of(),
                        new PipelineDraft.Output("atlas", Map.of("sourceId", "atlas-store", "table", "", "writeMode", "upsert"))),
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        store.create(base);
        var artifacts = new PipelineApiTest.FakeArtifactStore();
        artifacts.seed("version: tapstate/v1\nkind: source\nid: mysql\nconnector: mysql\nmode: cdc\nconfig: {}\n");
        artifacts.seed("version: tapstate/v1\nkind: source\nid: atlas-store\nconnector: mongodb\nconfig: {}\n");
        var userTable = new io.tapstate.spi.store.SourceTable("user",
                List.of(new io.tapstate.spi.store.SourceField("Host", "varchar"),
                        new io.tapstate.spi.store.SourceField("User", "varchar")),
                List.of("Host", "User"), List.of());
        var schema = new DiscoveredSourceModel("mysql", "mysql", 1,
                new io.tapstate.spi.store.SourceModel(List.of(userTable)));
        SchemaStore schemaStore = new SchemaStore() {
            public void save(DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
            public Optional<DiscoveredSourceModel> get(String id) { return "mysql".equals(id) ? Optional.of(schema) : Optional.empty(); }
        };
        var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
        var services = new PipelineApiTest.TestApp();
        var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, schemaStore,
                PlanAdvisories.none(), SchemaDerivation.none());
        var mapper = JsonMapper.builder().build();
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(store,
                services.artifactQueryService(artifacts), audit, apply));
        beans.registerSingleton("sources", new SourceProjectionService(apply,
                services.artifactQueryService(artifacts), services.artifactMutationService(artifacts, audit),
                new SourceRepresentation(TapstateCatalog::load)));
        beans.registerSingleton("schemas", new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore));

        var capturedContext = new AtomicReference<Map<String, Object>>();
        AiProviderClient stub = new AiProviderClient() {
            public void check(AiProviderSettings settings) { }
            public Optional<Map<String, Object>> propose(AiProviderSettings settings, List<Map<String, String>> messages,
                    Map<String, Object> context, java.util.function.Consumer<String> text) {
                capturedContext.set(context);
                text.accept("OK");
                return Optional.empty();
            }
        };
        var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class),
                providerController(stub), stub, mapper);

        Map<String, Object> workingWizard = Map.of(
                "root", Map.of("source", "mysql", "table", "user", "keys", List.of("Host", "User"),
                        "columns", List.of(), "transforms", List.of()),
                "relations", List.of(),
                "transforms", List.of(),
                "destinationSourceId", "atlas-store",
                "destinationTable", "user_permissions",
                "destinationWriteMode", "upsert");
        List<Map<String, Object>> lastDiagnostics = List.of(Map.of(
                "code", "TS0250005",
                "path", "relations[0].targetField",
                "reasonId", "missing-target-field",
                "reason", "object and array relations require a non-blank targetField",
                "ignoredSecret", "do-not-pass"));
        var body = Map.of("revision", 2,
                "messages", List.of(Map.of("role", "user", "text", "Fix targetField")),
                "workingWizard", workingWizard,
                "lastValidationDiagnostics", lastDiagnostics,
                "focus", Map.of("kind", "root", "nodeId", "root"));
        var out = new ByteArrayOutputStream();
        controller.assistant("p1", body, new MockHttpServletRequest("POST", "/pipelines/p1/draft:assistant"),
                new MockHttpServletResponse()).getBody().writeTo(out);

        assertThat(capturedContext.get()).containsKeys("sources", "currentWizard", "workingWizard", "lastValidationDiagnostics", "focus");
        List<String> keys = new java.util.ArrayList<>(capturedContext.get().keySet());
        assertThat(keys.indexOf("sources")).isLessThan(keys.indexOf("workingWizard"));
        assertThat(keys.indexOf("sources")).isLessThan(keys.indexOf("lastValidationDiagnostics"));
        assertThat(keys.indexOf("sources")).isLessThan(keys.indexOf("focus"));
        assertThat(capturedContext.get().get("lastValidationDiagnostics").toString()).doesNotContain("do-not-pass");

        Map<String, Object> outOfScopeWizard = Map.of(
                "root", Map.of("source", "mysql", "table", "secret_table", "keys", List.of("id"),
                        "columns", List.of(), "transforms", List.of()),
                "relations", List.of(), "transforms", List.of(),
                "destinationSourceId", "atlas-store", "destinationTable", "user_permissions", "destinationWriteMode", "upsert");
        var rejectedOut = new ByteArrayOutputStream();
        controller.assistant("p1", Map.of("revision", 2,
                        "messages", List.of(Map.of("role", "user", "text", "Edit")),
                        "workingWizard", outOfScopeWizard),
                new MockHttpServletRequest("POST", "/pipelines/p1/draft:assistant"),
                new MockHttpServletResponse()).getBody().writeTo(rejectedOut);
        assertThat(rejectedOut.toString(StandardCharsets.UTF_8))
                .contains(ControlError.MALFORMED_REQUEST.code(), "\"finishReason\":\"error\"");
    }

    @Test void workingWizardPreservesExplicitClearsAcrossFollowUpValidationRoundTrip() throws Exception {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        PipelineDraft stored = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.WIZARD, "Orders", null, null,
                new PipelineDraft.Wizard(
                        new PipelineDraft.Root("root", "mysql", "orders", List.of("id"), List.of()),
                        List.of(new PipelineDraft.Related("items", "root", "mysql", "order_items",
                                new PipelineDraft.Relation(
                                        List.of(new PipelineDraft.FieldPair("order_id", "id")),
                                        PipelineDraft.Shape.ARRAY, "items", List.of("item_id"), List.of("item_id")),
                                List.of())),
                        List.of(),
                        new PipelineDraft.Output("atlas", Map.of(
                                "sourceId", "atlas-store", "table", "orders", "writeMode", "upsert",
                                "matchFields", List.of("id"),
                                "matchFieldsByTable", Map.of("orders", List.of("id")),
                                "createMatchIndex", true))),
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        store.create(stored);
        var artifacts = new PipelineApiTest.FakeArtifactStore();
        artifacts.seed("version: tapstate/v1\nkind: source\nid: mysql\nconnector: mysql\nmode: cdc\nconfig: {}\n");
        artifacts.seed("version: tapstate/v1\nkind: source\nid: atlas-store\nconnector: mongodb\nconfig: {}\n");
        var ordersTable = new io.tapstate.spi.store.SourceTable("orders",
                List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of());
        var itemsTable = new io.tapstate.spi.store.SourceTable("order_items",
                List.of(new io.tapstate.spi.store.SourceField("item_id", "integer"),
                        new io.tapstate.spi.store.SourceField("order_id", "integer")),
                List.of("item_id"), List.of());
        var schema = new DiscoveredSourceModel("mysql", "mysql", 1,
                new io.tapstate.spi.store.SourceModel(List.of(ordersTable, itemsTable)));
        SchemaStore schemaStore = discoveredSchema(schema);
        var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
        var services = new PipelineApiTest.TestApp();
        var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, schemaStore,
                PlanAdvisories.none(), SchemaDerivation.none());
        var mapper = JsonMapper.builder().build();
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(store,
                services.artifactQueryService(artifacts), audit, apply));
        beans.registerSingleton("sources", new SourceProjectionService(apply,
                services.artifactQueryService(artifacts), services.artifactMutationService(artifacts, audit),
                new SourceRepresentation(TapstateCatalog::load)));
        beans.registerSingleton("schemas", new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore));

        var capturedWorkingWizard = new AtomicReference<Map<String, Object>>();
        AiProviderClient stub = new AiProviderClient() {
            public void check(AiProviderSettings settings) { }
            public Optional<Map<String, Object>> propose(AiProviderSettings settings, List<Map<String, String>> messages,
                    Map<String, Object> context, java.util.function.Consumer<String> text) {
                capturedWorkingWizard.set(AssistantWizardJson.object(context.get("workingWizard")));
                text.accept("OK");
                return Optional.empty();
            }
        };
        var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class),
                providerController(stub), stub, mapper);

        Map<String, Object> clearedWorkingWizard = new java.util.LinkedHashMap<>();
        clearedWorkingWizard.put("root", Map.of("source", "mysql", "table", "orders", "keys", List.of("id"),
                "columns", List.of(), "transforms", List.of()));
        clearedWorkingWizard.put("relations", List.of(Map.ofEntries(
                Map.entry("id", "items"), Map.entry("source", "mysql"), Map.entry("table", "order_items"),
                Map.entry("type", "sub_array"), Map.entry("primaryKey", List.of("item_id")),
                Map.entry("arrayKey", List.of()), Map.entry("targetField", "items"),
                Map.entry("conditions", List.of(Map.of("childKey", "order_id", "parentKey", "id"))),
                Map.entry("transforms", List.of()), Map.entry("children", List.of()))));
        clearedWorkingWizard.put("transforms", List.of());
        clearedWorkingWizard.put("destinationSourceId", "atlas-store");
        clearedWorkingWizard.put("destinationTable", "orders");
        clearedWorkingWizard.put("destinationWriteMode", "upsert");
        clearedWorkingWizard.put("destinationMatchFields", List.of());
        clearedWorkingWizard.put("destinationMatchFieldsByTable", Map.of());
        clearedWorkingWizard.put("destinationCreateMatchIndex", false);

        var out = new ByteArrayOutputStream();
        controller.assistant("orders", Map.of("revision", 1,
                        "messages", List.of(Map.of("role", "user", "text", "Rename destination table")),
                        "workingWizard", clearedWorkingWizard),
                new MockHttpServletRequest("POST", "/pipelines/orders/draft:assistant"),
                new MockHttpServletResponse()).getBody().writeTo(out);

        var current = stored.wizard();
        var withSettings = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.WIZARD, "Orders", null, null,
                new PipelineDraft.Wizard(current.root(), current.related(), current.transforms(), current.output(),
                        Map.of("root", Map.of("preImage", true))),
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        var followUp = controller.authorizedContext(withSettings, List.of(), Map.of(), clearedWorkingWizard);
        assertThat(followUp).containsKey("workingWizard");
        assertThat(mapper.writeValueAsString(followUp)).doesNotContain("sourceNodeConfigs", "preImage");
        Map<String, Object> forwarded = capturedWorkingWizard.get();
        assertThat(forwarded)
                .containsEntry("destinationCreateMatchIndex", false)
                .containsEntry("destinationMatchFields", List.of())
                .containsEntry("destinationMatchFieldsByTable", Map.of());
        Map<String, Object> forwardedRelation = AssistantWizardJson.object(
                AssistantWizardJson.list(forwarded.get("relations")).getFirst());
        assertThat(forwardedRelation).containsEntry("arrayKey", List.of());

        Map<String, Object> nextProposal = new java.util.LinkedHashMap<>(forwarded);
        nextProposal.put("destinationTable", "orders_v2");
        Map<String, Object> validated = controller.validate("orders", 1, nextProposal);
        assertThat(validated).containsEntry("valid", true);
        Map<String, Object> validatedWizard = AssistantWizardJson.object(validated.get("candidateWizard"));
        assertThat(validatedWizard)
                .containsEntry("destinationTable", "orders_v2")
                .containsEntry("destinationCreateMatchIndex", false)
                .containsEntry("destinationMatchFields", List.of())
                .containsEntry("destinationMatchFieldsByTable", Map.of());
        Map<String, Object> validatedRelation = AssistantWizardJson.object(
                AssistantWizardJson.list(validatedWizard.get("relations")).getFirst());
        assertThat(validatedRelation).containsEntry("arrayKey", List.of());
    }

    @Test void reducedInventoryKeepsWorkingWizardTablesAndDisablesProposalsWhenStillOverBudget() throws Exception {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        PipelineDraft stored = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.WIZARD, "Orders", null, null,
                new PipelineDraft.Wizard(
                        new PipelineDraft.Root("root", "mysql", "orders", List.of("id"), List.of()),
                        List.of(), List.of(),
                        new PipelineDraft.Output("atlas", Map.of(
                                "sourceId", "atlas-store", "table", "orders", "writeMode", "upsert"))),
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        store.create(stored);
        var artifacts = new PipelineApiTest.FakeArtifactStore();
        artifacts.seed("version: tapstate/v1\nkind: source\nid: mysql\nconnector: mysql\nmode: cdc\nconfig: {}\n");
        artifacts.seed("version: tapstate/v1\nkind: source\nid: atlas-store\nconnector: mongodb\nconfig: {}\n");
        var ordersTable = new io.tapstate.spi.store.SourceTable("orders",
                List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of());
        var itemsTable = new io.tapstate.spi.store.SourceTable("order_items",
                List.of(new io.tapstate.spi.store.SourceField("item_id", "integer"),
                        new io.tapstate.spi.store.SourceField("order_id", "integer")),
                List.of("item_id"), List.of());
        var bulkyTable = new io.tapstate.spi.store.SourceTable("bulky_table",
                List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of());
        var schema = new DiscoveredSourceModel("mysql", "mysql", 1,
                new io.tapstate.spi.store.SourceModel(List.of(ordersTable, itemsTable, bulkyTable)));
        SchemaStore schemaStore = new SchemaStore() {
            public void save(DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
            public Optional<DiscoveredSourceModel> get(String id) { return "mysql".equals(id) ? Optional.of(schema) : Optional.empty(); }
        };
        var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
        var services = new PipelineApiTest.TestApp();
        var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, schemaStore,
                PlanAdvisories.none(), SchemaDerivation.none());
        var mapper = JsonMapper.builder().build();
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(store,
                services.artifactQueryService(artifacts), audit, apply));
        beans.registerSingleton("sources", new SourceProjectionService(apply,
                services.artifactQueryService(artifacts), services.artifactMutationService(artifacts, audit),
                new SourceRepresentation(TapstateCatalog::load)));
        beans.registerSingleton("schemas", new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore));

        Map<String, Object> workingWithItems = Map.of(
                "root", Map.of("source", "mysql", "table", "orders", "keys", List.of("id"),
                        "columns", List.of(), "transforms", List.of()),
                "relations", List.of(Map.ofEntries(
                        Map.entry("id", "items"), Map.entry("source", "mysql"), Map.entry("table", "order_items"),
                        Map.entry("type", "sub_array"), Map.entry("primaryKey", List.of("item_id")),
                        Map.entry("targetField", "items"),
                        Map.entry("conditions", List.of(Map.of("childKey", "order_id", "parentKey", "id"))),
                        Map.entry("transforms", List.of()), Map.entry("children", List.of()))),
                "transforms", List.of(),
                "destinationSourceId", "atlas-store",
                "destinationTable", "orders_with_items",
                "destinationWriteMode", "upsert");

        var capturedContext = new AtomicReference<Map<String, Object>>();
        var allowReducedInventory = new java.util.concurrent.atomic.AtomicBoolean(true);
        AiProviderClient stub = new AiProviderClient() {
            public void check(AiProviderSettings settings) { }
            @Override public boolean proposalRequestFits(AiProviderSettings settings, List<Map<String, String>> messages,
                    Map<String, Object> context) {
                if (!Boolean.TRUE.equals(context.get("proposalEnabled"))) return true;
                return allowReducedInventory.get() && !context.get("sources").toString().contains("bulky_table");
            }
            public Optional<Map<String, Object>> propose(AiProviderSettings settings, List<Map<String, String>> messages,
                    Map<String, Object> context, java.util.function.Consumer<String> text) {
                capturedContext.set(context);
                text.accept("Updated.");
                return Boolean.TRUE.equals(context.get("proposalEnabled"))
                        ? Optional.of(workingWithItems) : Optional.empty();
            }
        };
        var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class),
                providerController(stub), stub, mapper);

        var reducedOut = new ByteArrayOutputStream();
        controller.assistant("orders", Map.of("revision", 1,
                        "messages", List.of(Map.of("role", "user", "text", "Rename output")),
                        "workingWizard", workingWithItems),
                new MockHttpServletRequest("POST", "/pipelines/orders/draft:assistant"),
                new MockHttpServletResponse()).getBody().writeTo(reducedOut);
        assertThat(reducedOut.toString(StandardCharsets.UTF_8)).contains("data-proposal");
        assertThat(capturedContext.get().get("sources").toString())
                .contains("orders", "order_items").doesNotContain("bulky_table");

        allowReducedInventory.set(false);
        var oversizedOut = new ByteArrayOutputStream();
        controller.assistant("orders", Map.of("revision", 1,
                        "messages", List.of(Map.of("role", "user", "text", "Rename output")),
                        "workingWizard", workingWithItems),
                new MockHttpServletRequest("POST", "/pipelines/orders/draft:assistant"),
                new MockHttpServletResponse()).getBody().writeTo(oversizedOut);
        assertThat(capturedContext.get())
                .containsEntry("proposalEnabled", false)
                .containsEntry("sources", List.of())
                .containsKey("schemaUnavailable")
                .doesNotContainKey("workingWizard");
        assertThat(oversizedOut.toString(StandardCharsets.UTF_8)).doesNotContain("data-proposal");

        // Crossing >40 discovered tables (selectedOnly) must still validate workingWizard against discovered tables.
        List<io.tapstate.spi.store.SourceTable> manyTables = new java.util.ArrayList<>();
        manyTables.add(new io.tapstate.spi.store.SourceTable("orders",
                List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of()));
        manyTables.add(new io.tapstate.spi.store.SourceTable("order_items",
                List.of(new io.tapstate.spi.store.SourceField("item_id", "integer"),
                        new io.tapstate.spi.store.SourceField("order_id", "integer")),
                List.of("item_id"), List.of()));
        for (int i = 0; i < 40; i++) {
            manyTables.add(new io.tapstate.spi.store.SourceTable("extra_" + i,
                    List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of()));
        }
        var largeSchema = new DiscoveredSourceModel("mysql", "mysql", 2, new io.tapstate.spi.store.SourceModel(manyTables));
        SchemaStore largeSchemaStore = new SchemaStore() {
            public void save(DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
            public Optional<DiscoveredSourceModel> get(String id) { return "mysql".equals(id) ? Optional.of(largeSchema) : Optional.empty(); }
        };
        var largeBeans = new DefaultListableBeanFactory();
        largeBeans.registerSingleton("drafts", new PipelineDraftService(store,
                services.artifactQueryService(artifacts), audit,
                new ApplyService(TapstateCatalog::load, artifacts, audit, largeSchemaStore,
                        PlanAdvisories.none(), SchemaDerivation.none())));
        largeBeans.registerSingleton("sources", new SourceProjectionService(
                new ApplyService(TapstateCatalog::load, artifacts, audit, largeSchemaStore,
                        PlanAdvisories.none(), SchemaDerivation.none()),
                services.artifactQueryService(artifacts), services.artifactMutationService(artifacts, audit),
                new SourceRepresentation(TapstateCatalog::load)));
        largeBeans.registerSingleton("schemas", new io.tapstate.control.core.SourceSchemaQueryService(artifacts, largeSchemaStore));
        allowReducedInventory.set(true);
        var largeController = new PipelineAssistantController(largeBeans.getBeanProvider(PipelineDraftService.class),
                largeBeans.getBeanProvider(SourceProjectionService.class),
                largeBeans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class),
                providerController(stub), stub, mapper);
        var selectedOnlyOut = new ByteArrayOutputStream();
        largeController.assistant("orders", Map.of("revision", 1,
                        "messages", List.of(Map.of("role", "user", "text", "Rename output")),
                        "workingWizard", workingWithItems),
                new MockHttpServletRequest("POST", "/pipelines/orders/draft:assistant"),
                new MockHttpServletResponse()).getBody().writeTo(selectedOnlyOut);
        assertThat(selectedOnlyOut.toString(StandardCharsets.UTF_8)).contains("data-proposal");
        assertThat(capturedContext.get()).containsKey("workingWizard");
        assertThat(capturedContext.get().get("sources").toString()).contains("orders", "order_items").doesNotContain("extra_0");

        // Oversized candidateWizard (>32 KiB) must be rejected on output so replay contract always holds.
        Map<String, Object> oversizedCandidate = new java.util.LinkedHashMap<>(workingWithItems);
        oversizedCandidate.put("transforms", List.of(Map.of(
                "id", "js-huge", "name", "js", "type", "js", "enabled", true,
                "config", Map.of("js", Map.of("script",
                        "function process(record, ctx) { /* " + "x".repeat(33_000) + " */ return record; }")))));
        assertThat(controller.validate("orders", 1, oversizedCandidate)).containsEntry("valid", false);
    }

    @Test void lastValidationDiagnosticsRetainsParamsReasonFromReturnedValidationDiagnostics() throws Exception {
        var store = new PipelineApiTest.FakePipelineDraftStore();
        PipelineDraft stored = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.WIZARD, "Orders", null, null,
                new PipelineDraft.Wizard(
                        new PipelineDraft.Root("root", "mysql", "orders", List.of("id"), List.of()),
                        List.of(), List.of(),
                        new PipelineDraft.Output("atlas", Map.of(
                                "sourceId", "atlas-store", "table", "orders", "writeMode", "upsert"))),
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        store.create(stored);
        var artifacts = new PipelineApiTest.FakeArtifactStore();
        artifacts.seed("version: tapstate/v1\nkind: source\nid: mysql\nconnector: mysql\nmode: cdc\nconfig: {}\n");
        artifacts.seed("version: tapstate/v1\nkind: source\nid: atlas-store\nconnector: mongodb\nconfig: {}\n");
        var ordersTable = new io.tapstate.spi.store.SourceTable("orders",
                List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of());
        var schema = new DiscoveredSourceModel("mysql", "mysql", 1,
                new io.tapstate.spi.store.SourceModel(List.of(ordersTable)));
        SchemaStore schemaStore = new SchemaStore() {
            public void save(DiscoveredSourceModel ignored) { throw new AssertionError("must not write schema"); }
            public Optional<DiscoveredSourceModel> get(String id) { return "mysql".equals(id) ? Optional.of(schema) : Optional.empty(); }
        };
        var audit = new AuditGate(new PipelineApiTest.RecordingAuditStore(), Clock.systemUTC());
        var services = new PipelineApiTest.TestApp();
        var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, schemaStore,
                PlanAdvisories.none(), SchemaDerivation.none());
        var mapper = JsonMapper.builder().build();
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(store,
                services.artifactQueryService(artifacts), audit, apply));
        beans.registerSingleton("sources", new SourceProjectionService(apply,
                services.artifactQueryService(artifacts), services.artifactMutationService(artifacts, audit),
                new SourceRepresentation(TapstateCatalog::load)));
        beans.registerSingleton("schemas", new io.tapstate.control.core.SourceSchemaQueryService(artifacts, schemaStore));

        var capturedDiagnostics = new AtomicReference<List<Map<String, Object>>>();
        AiProviderClient stub = new AiProviderClient() {
            public void check(AiProviderSettings settings) { }
            @SuppressWarnings("unchecked")
            public Optional<Map<String, Object>> propose(AiProviderSettings settings, List<Map<String, String>> messages,
                    Map<String, Object> context, java.util.function.Consumer<String> text) {
                capturedDiagnostics.set((List<Map<String, Object>>) context.get("lastValidationDiagnostics"));
                text.accept("OK");
                return Optional.empty();
            }
        };
        var controller = new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class),
                providerController(stub), stub, mapper);

        Map<String, Object> invalidUnionCandidate = Map.of(
                "root", Map.of("source", "mysql", "table", "orders", "keys", List.of("id"),
                        "columns", List.of(), "transforms", List.of()),
                "relations", List.of(),
                "transforms", List.of(Map.of("id", "u1", "name", "union", "type", "union", "enabled", true,
                        "config", Map.of("union", Map.of("from", List.of("mysql.unknown_table"))))),
                "destinationSourceId", "atlas-store",
                "destinationTable", "orders",
                "destinationWriteMode", "upsert");
        Map<String, Object> validationResult = controller.validate("orders", 1, invalidUnionCandidate);
        assertThat(validationResult).containsEntry("valid", false);
        Map<String, Object> returnedDiagnostic = new java.util.LinkedHashMap<>(AssistantWizardJson.object(
                AssistantWizardJson.list(AssistantWizardJson.object(validationResult.get("validation")).get("diagnostics"))
                        .getFirst()));
        Map<String, Object> paramsWithExtra = new java.util.LinkedHashMap<>(
                AssistantWizardJson.object(returnedDiagnostic.get("params")));
        paramsWithExtra.put("secret", "drop-me");
        returnedDiagnostic.put("params", paramsWithExtra);

        Map<String, Object> topLevelPreferred = Map.of(
                "code", "TS0250005",
                "reason", "explicit top-level reason",
                "params", Map.of("reason", "nested-fallback", "secret", "drop-me"));

        var out = new ByteArrayOutputStream();
        controller.assistant("orders", Map.of("revision", 1,
                        "messages", List.of(Map.of("role", "user", "text", "Fix union error")),
                        "lastValidationDiagnostics", List.of(returnedDiagnostic, topLevelPreferred)),
                new MockHttpServletRequest("POST", "/pipelines/orders/draft:assistant"),
                new MockHttpServletResponse()).getBody().writeTo(out);

        assertThat(capturedDiagnostics.get()).hasSize(2);
        assertThat(capturedDiagnostics.get().getFirst())
                .containsEntry("code", PipelineDraftError.INVALID.code())
                .containsEntry("reason", "wizard union input must reference a table in a selected Source schema")
                .doesNotContainKeys("params", "secret");
        assertThat(capturedDiagnostics.get().get(1))
                .containsEntry("code", "TS0250005")
                .containsEntry("reason", "explicit top-level reason")
                .doesNotContainKeys("params", "secret");
        assertThat(capturedDiagnostics.get().toString()).doesNotContain("drop-me");
    }
    static PipelineDraft draft() {
        return new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.WIZARD, "Orders", null, null,
                new PipelineDraft.Wizard(new PipelineDraft.Root("root", "src", "orders", List.of("id"), List.of()),
                        List.of(), List.of(), new PipelineDraft.Output("atlas", Map.of("sourceId", "dst", "table", "orders", "writeMode", "upsert"))),
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
    }
    private static PipelineAssistantController controller(PipelineDraftService service) {
        var beans = new DefaultListableBeanFactory(); beans.registerSingleton("drafts", service);
        return new PipelineAssistantController(beans.getBeanProvider(PipelineDraftService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceProjectionService.class),
                beans.getBeanProvider(io.tapstate.control.core.SourceSchemaQueryService.class), null,
                new OpenAiCompatibleClient(), JsonMapper.builder().build());
    }

    private static AiProviderController providerController() {
        return providerController(new OpenAiCompatibleClient());
    }

    private static AiProviderController providerController(AiProviderClient client) {
        return providerController(client, () -> {});
    }

    static AiProviderController providerController(AiProviderClient client, Runnable active) {
        AiProviderSettingsStore store = new AiProviderSettingsStore() {
            public java.util.Optional<AiProviderSettingsStore.Settings> get(String owner) {
                return java.util.Optional.of(new AiProviderSettingsStore.Settings("openai-compatible", "https://api.openai.com/v1", "model", "sk-test"));
            }
            public void put(String owner, AiProviderSettingsStore.Settings settings) { }
            public void delete(String owner) { }
        };
        var audit = new AuditStore() {
            public void record(io.tapstate.spi.store.AuditRecord record) { }
            public List<io.tapstate.spi.store.AuditRecord> query(Instant since, int limit) { return List.of(); }
        };
        AiProviderService service = new AiProviderService(store, new AuditGate(audit, Clock.systemUTC()));
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("mode", AuthenticationMode.CLOUD);
        return new AiProviderController(null, null, beans.getBeanProvider(AuthenticationMode.class), client) {
            @Override Workspace workspace(HttpServletRequest request) { return new Workspace("workspace", active); }
            @Override AiProviderService service() { return service; }
        };
    }
}
