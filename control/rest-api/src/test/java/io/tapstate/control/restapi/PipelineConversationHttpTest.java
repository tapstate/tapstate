package io.tapstate.control.restapi;

import io.tapstate.control.core.*;
import io.tapstate.spi.store.*;
import io.tapstate.spi.store.AiConversationStore.*;
import java.util.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;

/** Exercises servlet bindings and durable conversation services with a deterministic storage boundary. */
class PipelineConversationHttpTest {
    private static final String ROOT = "/pipelines/orders/ai/conversations";
    private final JsonMapper json = JsonMapper.builder().build();
    private final ConversationStoreFixture fixture;
    private final PipelineDraftStore drafts = mock(PipelineDraftStore.class);
    private final SourceProjectionService sources = mock(SourceProjectionService.class);
    private final PipelineDraft draft = PipelineAssistantControllerTest.draft();
    private final AiProviderClient model = mock(AiProviderClient.class);
    private final AiProviderController providers = mock(AiProviderController.class);
    private final SourceSchemaQueryService schemas = mock(SourceSchemaQueryService.class);
    private final PipelineConversationController controller;
    private final PipelineDraftController draftController;

    PipelineConversationHttpTest() {
        fixture = new ConversationStoreFixture(new PipelineDraftSummary("orders", PipelineDraft.Mode.WIZARD,
                "Orders", null, 1, null, null, null, draft.createdAt(), draft.updatedAt(), "author"));
        when(fixture.store.localAccount("author")).thenReturn(Optional.of("immutable-account"));
        when(drafts.conversations()).thenReturn(Optional.of(fixture.store));
        when(drafts.get("orders")).thenReturn(Optional.of(draft));
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("drafts", new PipelineDraftService(drafts));
        var available = new HashMap<String, io.tapstate.core.model.SourceResource>();
        for (String id : List.of("src", "dst", "alternate")) {
            available.put(id, new io.tapstate.core.model.SourceResource(id, null, id.equals("dst") ? "mongodb" : "mysql",
                    Map.of(), null, null, null, null));
        }
        when(sources.conversationVisibility()).thenReturn(ConversationDependencies.visibility(available));
        beans.registerSingleton("sources", sources);
        beans.registerSingleton("schemas", schemas);
        for (String source : List.of("src", "alternate")) {
            when(schemas.findForCurrentConfiguration(eq(source), any())).thenReturn(Optional.of(new SchemaReport(source, "mysql",
                    List.of(new SchemaReport.Table("orders", List.of(new SchemaReport.Field("id", "int")),
                            List.of("id"), List.of())), 1)));
        }
        when(providers.workspace(any())).thenReturn(new AiProviderController.Workspace("local", () -> {}));
        when(providers.assistantRoute("local", model)).thenThrow(AiProviderService.error(ControlError.AI_NOT_CONFIGURED));
        var service = beans.getBeanProvider(PipelineDraftService.class);
        var assistant = new PipelineAssistantController(service, beans.getBeanProvider(SourceProjectionService.class),
                beans.getBeanProvider(SourceSchemaQueryService.class), providers, model, json);
        var requests = new ConversationRequests(service, providers, assistant, json);
        controller = new PipelineConversationController(requests);
        draftController = new PipelineDraftController(service, json, beans.getBeanProvider(DraftNodeModels.class),
                io.tapstate.messages.MessageCatalog.bundled(), requests);
        var token = new VerifiedToken("author", io.tapstate.control.core.Scope.WRITE);
        var original = new CredentialAuthentication(token, Optional.empty(), Optional.empty(), () -> {});
        SecurityContextHolder.getContext().setAuthentication(new TapstateAuthentication(TapstatePrincipal.humanJwt(token), original));
    }

    private void enableModel() {
        var settings = new AiProviderSettings("openai-compatible", "https://api.example.test/v1", "test", "test");
        doReturn(new AiProviderController.Route(settings, model)).when(providers).assistantRoute("local", model);
    }

    @AfterEach void clearAuthentication() { SecurityContextHolder.clearContext(); }

    private MockMvc client() {
        return MockMvcBuilders.standaloneSetup(controller, draftController)
                .setControllerAdvice(new ApiExceptionHandler(io.tapstate.messages.MessageCatalog.bundled())).build();
    }
    @SuppressWarnings("unchecked")
    private Map<String, Object> request(MockMvc client, MockHttpServletRequestBuilder request, int status) throws Exception {
        var response = client.perform(request).andReturn().getResponse();
        assertThat(response.getStatus()).as(response.getContentAsString()).isEqualTo(status);
        assertThat(response.getHeader("Cache-Control")).contains("no-store");
        return response.getContentAsString().isEmpty() ? Map.of() : json.readValue(response.getContentAsString(), Map.class);
    }
    private MockHttpServletRequestBuilder body(MockHttpServletRequestBuilder request, Object body) {
        return request.contentType("application/json").content(json.writeValueAsString(body));
    }
    private Map<String, Object> create(MockMvc client) throws Exception {
        return request(client, body(post(ROOT), Map.of("createKey", System.currentTimeMillis() + ":" + UUID.randomUUID(),
                "draftETag", DraftVersionTag.format(fixture.db.draft()))), 201);
    }

    @Test void firstCreationRequiresTheOriginalDraftEvenWhenTimestampsMatch() throws Exception {
        var client = client();
        String key = System.currentTimeMillis() + ":" + UUID.randomUUID();
        var request = Map.of("createKey", key, "title", "Original title", "draftETag", "\"1\"");
        request(client, body(post(ROOT), Map.of("createKey", key)), 400);
        var head = request(client, body(post(ROOT), request), 201);
        when(fixture.db.draft()).thenReturn(new PipelineDraftSummary("orders", PipelineDraft.Mode.WIZARD,
                "Orders", null, 2, null, null, null, draft.createdAt(), draft.updatedAt(), "author"));
        assertThat(request(client, body(post(ROOT), request), 201)).containsEntry("id", head.get("id"));
        var stale = Map.of("createKey", System.currentTimeMillis() + ":" + UUID.randomUUID(), "draftETag", request.get("draftETag"));
        assertThat(request(client, body(post(ROOT), stale), 412))
                .containsEntry("code", ControlError.AI_CONVERSATION_CHANGED.code());
        verify(fixture.db, times(1)).create(any());
    }

    private Map<String, Object> submission(Map<String, Object> head, String key) {
        var result = new LinkedHashMap<String, Object>();
        result.put("clientTurnId", key); result.put("expectedVersion", head.get("version"));
        result.put("branchId", head.get("branchId")); result.put("capability", "pipeline-assist");
        result.put("revision", 1); result.put("draftETag", head.get("draftETag"));
        result.put("text", "Design one record per order");
        return result;
    }

    private Map<String, Object> candidate() {
        var wizard = AssistantWizardJson.object(PipelineDraftJson.write(json, draft).get("wizard"));
        var view = AssistantWizardJson.view(wizard);
        view.put("destinationTable", "order_documents");
        return view;
    }

    private String stream(MockMvc client, String turn, String after) throws Exception {
        var builder = get(turn + "/attempts/1/events");
        if (after != null) builder.header("Last-Event-ID", after);
        var result = client.perform(builder).andReturn();
        result.getAsyncResult(10_000);
        var response = result.getResponse();
        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.getHeader("Cache-Control")).contains("no-store");
        return response.getContentAsString();
    }

    private String propose(MockMvc client, String path, Map<String, Object> head) throws Exception {
        return propose(client, path, head, candidate());
    }

    private String propose(MockMvc client, String path, Map<String, Object> head,
                           Map<String,Object> candidate) throws Exception {
        enableModel();
        when(model.proposeBudgeted(any(), anyList(), anyString(), anyMap(), any())).thenAnswer(call -> {
            call.getArgument(4, AiProviderClient.Output.class).accept("One document per order.");
            return Optional.of(candidate);
        });
        var submitted = request(client, body(post(path + "/turns"), submission(head, "model")), 202);
        String turn = path + "/turns/" + submitted.get("turnId");
        assertThat(stream(client, turn, null)).contains("data-proposal", "order_documents", "completed");
        assertThat(stream(client, turn, submitted.get("turnId") + ".1.1"))
                .doesNotContain("id: " + submitted.get("turnId") + ".1.1\n").contains("data-proposal");
        var fresh = request(client, get(path), 200);
        assertThat(fresh).containsEntry("nextAction", "review").containsEntry("titleSource", "automatic");
        var proposal = AssistantWizardJson.object(fresh.get("proposal"));
        assertThat(proposal).containsEntry("status", "pending");
        return path + "/proposals/" + proposal.get("id");
    }

    private static final class DeliveryScope {
        final ArtifactQueryService artifacts = mock(ArtifactQueryService.class);
        List<io.tapstate.core.model.TableRef> tables = List.of(
                io.tapstate.core.model.TableRef.literal("orders"), io.tapstate.core.model.TableRef.literal("customers"));
        final SourceProjectionService projection = new SourceProjectionService(mock(ApplyService.class), artifacts,
                mock(ArtifactMutationService.class), mock(SourceRepresentation.class));

        DeliveryScope() {
            when(artifacts.resourceInventory("source")).thenAnswer(call -> {
                var source = new io.tapstate.core.model.SourceResource("src", null, "mysql", Map.of(), null, tables, null, null);
                return new ArtifactQueryService.ResourceInventory(List.of(new StoredResource(source, "scope")),
                        Optional.empty(), Optional.empty(), Set.of());
            });
        }

        void removeOrders() { tables = List.of(io.tapstate.core.model.TableRef.literal("customers")); }
    }

    private String retainedReply(int count) throws Exception {
        var head = create(client());
        String id = (String) head.get("id");
        var dependencies = ConversationDependencies.capture(Set.of("src"), Map.of("src", Set.of("orders")));
        var state = ConversationState.Head.empty(null, "digest").progress(1, ConversationState.Path.empty(),
                new ConversationState.Generation("t", "1", "completed"), dependencies, 0);
        fixture.db.update(new Header(id, "create", 2, 1, json.writeValueAsString(state)), 1);
        fixture.db.save(id, new Attempt("t", "1", 0, json.writeValueAsString(new ConversationState.Run(
                new ConversationState.Basis("tag", "requirements"), "completed", count, dependencies, "answer", null, count * 40))));
        for (int sequence = 1; sequence <= count; sequence++) {
            Map<String, Object> part = sequence == count ? Map.of("type", "finish", "state", "completed")
                    : sequence == count - 1 ? Map.of("type", "data-proposal", "proposalId", "p", "data",
                            Map.of("candidateWizard", Map.of("title", "restricted-proposal")))
                    : Map.of("type", "text-delta", "delta", "authorized-reply-" + sequence);
            fixture.db.append(id, new Part("t", "1", sequence, json.writeValueAsString(part)));
        }
        return id;
    }

    private String scopedHistory() throws Exception {
        String id = retainedReply(3);
        var dependencies = ConversationDependencies.capture(Set.of("src"), Map.of("src", Set.of("orders")));
        var path = ConversationState.Path.empty().advance("t", "main", null)
                .decide("confirm", new ConversationState.Requirement("r", "t", "1"), 1);
        var head = ConversationState.Head.empty(null, "digest").progress(1, path,
                new ConversationState.Generation("t", "1", "completed"), dependencies, 0).nameIntent("Restricted order title");
        fixture.db.update(new Header(id, "create", 3, 1, json.writeValueAsString(head)), 2);
        fixture.db.append(id, new Turn("t", 1, "question", json.writeValueAsString(new ConversationState.Question(
                "Restricted order question", "digest", null, "1", path, 2, null, List.of(), null, null))));
        return id;
    }

    @ParameterizedTest
    @ValueSource(strings = {"malformed", "null", "empty", "missing-review", "missing-result", "extra-review",
            "extra-result", "extra-nested", "status", "revision", "fractional-revision", "state", "version",
            "conversation", "null-result", "digest", "draft-tag", "attempt", "draft-tag-payload",
            "draft-tag-revision", "draft-tag-overflow", "attempt-overflow", "running-state"})
    void unreadableActionReceiptUsesStorageDiagnostic(String damage) throws Exception {
        var first = client();
        String id = (String) create(first).get("id");
        String data = damagedReceipt(id, damage);
        fixture.db.recordReceipt(id, "damaged", data);
        assertUnreadableReceipt(first, get(ROOT + "/" + id + "/actions/damaged"), "malformed".equals(damage));
        verify(fixture.db, never()).replaceDraft(any());
        verify(providers, never()).assistantRoute("local", model);
    }

    @ParameterizedTest
    @ValueSource(strings = {"unpublished", "published", "revision-only", "hash-only", "long-boundary"})
    void actionReceiptsRetainEveryEmittedDraftTagAndResultShape(String publication) throws Exception {
        var first = client();
        String id = (String) create(first).get("id");
        long revision = "long-boundary".equals(publication) ? Long.MAX_VALUE : 2;
        Long published = Set.of("published", "revision-only", "long-boundary").contains(publication) ? revision : null;
        String artifact = Set.of("published", "hash-only", "long-boundary").contains(publication) ? "a".repeat(64) : null;
        String tag = DraftVersionTag.format(revision, published, artifact);
        for (String status : List.of("applied", "rejected")) {
            fixture.db.recordReceipt(id, status, json.writeValueAsString(Map.of("digest", "a".repeat(64),
                    "status", status, "revision", revision, "draftETag", tag)));
            assertThat(request(first, get(ROOT + "/" + id + "/actions/" + status), 200))
                    .containsOnlyKeys("status", "revision", "draftETag").containsEntry("status", status).containsEntry("draftETag", tag);
        }
        for (String state : List.of("accepted", "cancelled")) {
            var result = Map.of("conversationId", id, "turnId", "t", "attemptId", Long.toString(revision),
                    "state", state, "version", revision);
            fixture.db.recordReceipt(id, state, json.writeValueAsString(Map.of("digest", "a".repeat(64), "result", result)));
            var receipt = request(first, get(ROOT + "/" + id + "/actions/" + state), 200);
            assertThat(receipt).containsOnlyKeys("result");
            var restored = AssistantWizardJson.object(receipt.get("result"));
            assertThat(restored).containsOnlyKeys("conversationId", "turnId", "attemptId", "state", "version")
                    .containsEntry("conversationId", id).containsEntry("state", state).containsEntry("attemptId", Long.toString(revision));
            assertThat(((Number) restored.get("version")).longValue()).isEqualTo(revision);
        }
        verify(fixture.db, never()).replaceDraft(any());
        verify(providers, never()).assistantRoute("local", model);
    }

    private String damagedReceipt(String id, String damage) {
        if ("malformed".equals(damage)) return "private-payload";
        if ("null".equals(damage)) return "null";
        if ("empty".equals(damage)) return "{}";
        var result = new LinkedHashMap<String, Object>(Map.of("conversationId", id, "turnId", "t",
                "attemptId", "1", "state", "accepted", "version", 2));
        boolean review = Set.of("missing-review", "extra-review", "status", "revision", "fractional-revision", "draft-tag",
                "draft-tag-payload", "draft-tag-revision", "draft-tag-overflow").contains(damage);
        var receipt = new LinkedHashMap<String, Object>();
        receipt.put("digest", "a".repeat(64));
        if (review) receipt.putAll(Map.of("status", "applied", "revision", 2, "draftETag", "\"2\""));
        else receipt.put("result", result);
        switch (damage) {
            case "missing-review" -> receipt.remove("draftETag");
            case "missing-result" -> result.remove("turnId");
            case "extra-review", "extra-result" -> receipt.put("privateField", "private-payload");
            case "extra-nested" -> result.put("privateField", "private-payload");
            case "status" -> receipt.put("status", "private-payload");
            case "revision" -> receipt.put("revision", 0);
            case "fractional-revision" -> receipt.put("revision", 1.5);
            case "state" -> result.put("state", "private-payload");
            case "version" -> result.put("version", 0);
            case "conversation" -> result.put("conversationId", "other");
            case "null-result" -> receipt.put("result", null);
            case "digest" -> receipt.remove("digest");
            case "draft-tag" -> receipt.put("draftETag", null);
            case "attempt" -> result.put("attemptId", 1);
            case "draft-tag-payload" -> receipt.put("draftETag", "private-payload");
            case "draft-tag-revision" -> receipt.put("draftETag", "\"3\"");
            case "draft-tag-overflow" -> receipt.put("draftETag", "\"2:9223372036854775808:\"");
            case "attempt-overflow" -> result.put("attemptId", "9223372036854775808");
            case "running-state" -> result.put("state", "running");
            default -> throw new IllegalArgumentException(damage);
        }
        return json.writeValueAsString(receipt);
    }

    private void assertUnreadableReceipt(MockMvc client, MockHttpServletRequestBuilder operation, boolean parserCause) throws Exception {
        var result = client.perform(operation).andReturn();
        var response = result.getResponse();
        assertThat(response.getStatus()).as(response.getContentAsString()).isEqualTo(500);
        assertThat(response.getHeader("Cache-Control")).contains("no-store");
        var failure = json.readValue(response.getContentAsString(), Map.class);
        assertThat(failure).containsEntry("code", IoError.DOCUMENT_UNREADABLE.code());
        assertThat(AssistantWizardJson.object(failure.get("params"))).containsEntry("field", "data");
        assertThat(response.getContentAsString()).doesNotContain("private-payload", "privateField", "Design one record per order");
        assertThat(result.getResolvedException()).isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                error -> {
                    assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    if (parserCause) assertThat(error.getCause()).isInstanceOf(IllegalArgumentException.class)
                            .hasCauseInstanceOf(tools.jackson.core.JacksonException.class);
                });
    }

    @ParameterizedTest
    @ValueSource(strings = {"malformed", "missing", "extra"})
    void rejectedActionReplayRefusesUnreadableReceipt(String damage) throws Exception {
        var first = client();
        var head = create(first);
        String id = (String) head.get("id");
        String path = ROOT + "/" + id;
        String proposal = propose(first, path, head);
        var fresh = request(first, get(path), 200);
        var rejection = Map.of("expectedVersion", fresh.get("version"), "actionKey", "dismiss");
        request(first, body(post(proposal + ":reject"), rejection), 204);
        damageRecordedReceipt(id, "dismiss", damage, "status");
        assertUnreadableReceipt(first, body(post(proposal + ":reject"), rejection), "malformed".equals(damage));
        verify(fixture.db, never()).replaceDraft(any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"malformed", "missing", "extra"})
    void retryActionReplayRefusesUnreadableReceipt(String damage) throws Exception {
        var first = client();
        var head = create(first);
        String id = (String) head.get("id");
        String path = ROOT + "/" + id;
        var accepted = request(first, body(post(path + "/turns"), submission(head, "question")), 202);
        var fresh = request(first, get(path), 200);
        var retry = Map.of("expectedVersion", fresh.get("version"), "expectedAttempt", "1", "actionKey", "retry");
        String turn = path + "/turns/" + accepted.get("turnId");
        request(first, body(post(turn + ":retry"), retry), 202);
        damageRecordedReceipt(id, "retry", damage, "result");
        assertUnreadableReceipt(first, body(post(turn + ":retry"), retry), "malformed".equals(damage));
        verify(providers, times(2)).assistantRoute("local", model);
        verify(fixture.db, never()).replaceDraft(any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"malformed", "missing", "extra"})
    void appliedActionReplayRefusesUnreadableReceipt(String damage) throws Exception {
        var first = client();
        var head = create(first);
        String id = (String) head.get("id");
        String path = ROOT + "/" + id;
        String proposal = propose(first, path, head);
        var fresh = request(first, get(path), 200);
        var mutation = new LinkedHashMap<>(PipelineDraftJson.write(json, draft));
        mutation.put("wizard", AssistantWizardJson.wire(candidate(), AssistantWizardJson.object(mutation.get("wizard"))));
        var proof = request(first, body(post(proposal + ":review"), Map.of("draft", mutation,
                "draftETag", fresh.get("draftETag"), "expectedVersion", fresh.get("version"))), 200);
        when(fixture.db.replaceDraft(any())).thenReturn(PipelineDraftMutation.REPLACED);
        request(first, reviewedPut((String) proof.get("draftETag"), (String) proof.get("reviewToken"), mutation), 200);
        damageRecordedReceipt(id, "apply-model", damage, "revision");
        assertUnreadableReceipt(first, reviewedPut((String) proof.get("draftETag"), (String) proof.get("reviewToken"), mutation),
                "malformed".equals(damage));
        verify(fixture.db, times(1)).replaceDraft(any());
    }

    @SuppressWarnings("unchecked")
    private void damageRecordedReceipt(String id, String action, String damage, String required) {
        var original = json.readValue(fixture.db.receipt(id, action).orElseThrow(), LinkedHashMap.class);
        if ("missing".equals(damage)) original.remove(required);
        if ("extra".equals(damage)) original.put("privateField", "private-payload");
        fixture.db.recordReceipt(id, action, "malformed".equals(damage) ? "private-payload" : json.writeValueAsString(original));
    }

    @ParameterizedTest
    @ValueSource(strings = {"private-payload", "null", "{\"acceptedVersion\":2}"})
    void unreadableQuestionUsesStorageDiagnosticWhenReopeningMessages(String data) throws Exception {
        String id = scopedHistory();
        fixture.db.append(id, new Turn("t", 1, "question", data));

        var failure = request(client(), get(historyEndpoint(id, "messages")), 500);
        assertThat(failure).containsEntry("code", IoError.DOCUMENT_UNREADABLE.code());
        assertThat(json.writeValueAsString(failure)).doesNotContain("private-payload", "restricted-proposal",
                "authorized-reply", "Restricted order question");
    }

    @ParameterizedTest
    @ValueSource(strings = {"private-payload", "null", "{}", "{\"type\":\"text-delta\"}",
            "{\"type\":\"text-delta\",\"delta\":\"ok\",\"privateField\":\"private-payload\"}",
            "{\"type\":\"data-unknown\",\"data\":\"private-payload\"}",
            "{\"type\":\"text-start\",\"id\":false}", "{\"type\":\"text-end\",\"id\":{}}",
            "{\"type\":\"data-status\",\"data\":\"private-payload\"}",
            "{\"type\":\"data-status\",\"data\":{\"state\":\"needs-input\",\"reason\":\"ambiguous-table\",\"choices\":[{\"sourceId\":\"src\",\"table\":\"orders\",\"privateField\":\"private-payload\"}]}}",
            "{\"type\":\"data-status\",\"data\":{\"state\":\"needs-input\",\"reason\":\"ambiguous-table\",\"companionTables\":[{\"sourceId\":\"src\",\"table\":\"orders\",\"privateField\":\"private-payload\"}]}}",
            "{\"type\":\"data-status\",\"data\":{\"state\":\"needs-input\",\"reason\":\"ambiguous-table\",\"unresolvedTables\":[{\"sourceId\":\"src\",\"table\":\"orders\",\"privateField\":\"private-payload\"}]}}",
            "{\"type\":\"data-status\",\"data\":{\"state\":\"needs-input\",\"reason\":\"ambiguous-table\",\"choices\":[{\"sourceId\":\"src\",\"table\":{\"privateField\":\"private-payload\"}}]}}",
            "{\"type\":\"data-status\",\"data\":{\"state\":\"needs-input\",\"reason\":\"ambiguous-table\",\"choices\":[\"private-payload\"]}}",
            "{\"type\":\"data-status\",\"data\":{\"state\":\"needs-input\",\"diagnostics\":[{\"code\":\"TS0210012\",\"params\":{},\"privateField\":\"private-payload\"}]}}",
            "{\"type\":\"data-status\",\"data\":{\"state\":\"needs-input\",\"diagnostics\":[{\"code\":\"TS0210012\",\"params\":{\"privateField\":\"private-payload\"}}]}}",
            "{\"type\":\"data-status\",\"data\":{\"state\":\"needs-input\",\"diagnostics\":[{\"code\":\"TS0210012\",\"params\":{\"path\":{\"privateField\":\"private-payload\"}}}]}}",
            "{\"type\":\"data-status\",\"data\":{\"state\":\"needs-input\",\"diagnostics\":[{\"code\":\"TS0210012\",\"params\":{},\"message\":{\"privateField\":\"private-payload\"}}]}}",
            "{\"type\":\"data-status\",\"data\":{\"state\":\"needs-input\",\"diagnostics\":[\"private-payload\"]}}",
            "{\"type\":\"data-proposal\",\"data\":[],\"proposalId\":\"p\"}",
            "{\"type\":\"data-progress\",\"data\":{\"stage\":\"design\",\"state\":\"started\",\"extra\":\"private-payload\"}}",
            "{\"type\":\"data-decision\",\"data\":{\"action\":\"withdraw\"}}",
            "{\"type\":\"finish\",\"state\":\"failed\",\"code\":\"private-payload\"}",
            "{\"type\":\"finish\",\"state\":\"failed\",\"code\":\"TS0210001\",\"params\":{\"reason\":\"private-payload\"}}",
            "{\"type\":\"finish\",\"state\":\"completed\",\"privateField\":\"private-payload\"}"})
    void unreadablePartIsCodedAcrossHistoryAndSnapshot(String data) throws Exception {
        String id = scopedHistory();
        var broken = List.of(new Part("t", "1", 1, data),
                new Part("t", "1", 2, json.writeValueAsString(Map.of("type", "text-delta", "delta", "authorized-reply"))),
                new Part("t", "1", 3, json.writeValueAsString(Map.of("type", "finish", "state", "completed"))));
        doReturn(Map.of(new Ref(id, "t", "1"), broken)).when(fixture.db).initialParts(anyList(), anyInt());
        doReturn(broken).when(fixture.db).parts(eq(id), eq("t"), eq("1"), anyLong(), anyLong(), anyInt());
        for (String operation : List.of("messages", "snapshot", "events")) {
            var failure = request(client(), get(historyEndpoint(id, operation)), 500);
            assertThat(failure).containsEntry("code", IoError.DOCUMENT_UNREADABLE.code());
            assertThat(AssistantWizardJson.object(failure.get("params"))).containsEntry("field", "data").containsEntry("id", "t/1/1");
            assertThat(json.writeValueAsString(failure)).doesNotContain("private-payload",
                    "Restricted order question", "authorized-reply");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"titleDependencies", "dependencies", "requirements"})
    void incompleteHeaderUsesStorageDiagnosticForListAndDetail(String field) throws Exception {
        String id = (String) create(client()).get("id");
        String data = json.writeValueAsString(ConversationState.Head.empty("private-payload", "digest"));
        String damaged = data.replace("\"" + field + "\":[]", "\"" + field + "\":null");
        assertThat(damaged).isNotEqualTo(data);
        fixture.db.update(new Header(id, "create", 2, 1, damaged), 1);
        for (String path : List.of(ROOT, ROOT + "/" + id)) {
            var failure = request(client(), get(path), 500);
            assertThat(failure).containsEntry("code", IoError.DOCUMENT_UNREADABLE.code());
            assertThat(AssistantWizardJson.object(failure.get("params"))).containsEntry("field", "data");
            assertThat(json.writeValueAsString(failure)).doesNotContain("private-payload");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"middle", "final", "empty", "identity"})
    void incompleteCommittedReplyUsesStorageDiagnosticAcrossHistoryAndSnapshot(String damage) throws Exception {
        String id = scopedHistory();
        var first = new Part("t", "1", 1, json.writeValueAsString(Map.of("type", "text-delta", "delta", "private-reply")));
        var second = new Part("t", "1", 2, json.writeValueAsString(Map.of("type", "text-delta", "delta", "private-middle")));
        var last = new Part("t", "1", 3, json.writeValueAsString(Map.of("type", "finish", "state", "completed")));
        var damaged = switch (damage) {
            case "middle" -> List.of(first, last);
            case "final" -> List.of(first, second);
            case "empty" -> List.<Part>of();
            default -> List.of(new Part("other", "1", 1, first.data()), second, last);
        };
        doReturn(Map.of(new Ref(id, "t", "1"), damaged)).when(fixture.db).initialParts(anyList(), anyInt());
        doReturn(damaged).when(fixture.db).parts(eq(id), eq("t"), eq("1"), anyLong(), anyLong(), anyInt());
        for (String operation : List.of("messages", "snapshot")) {
            var failure = request(client(), get(historyEndpoint(id, operation)), 500);
            assertThat(failure).containsEntry("code", IoError.DOCUMENT_UNREADABLE.code());
            assertThat(AssistantWizardJson.object(failure.get("params"))).containsEntry("field", "seq");
            assertThat(json.writeValueAsString(failure)).doesNotContain("private-reply", "private-middle",
                    "Restricted order question", "restricted-proposal");
        }
    }

    private String historyEndpoint(String id, String operation) {
        return ROOT + switch (operation) {
            case "list" -> "";
            case "detail" -> "/" + id;
            case "messages" -> "/" + id + "/messages";
            case "snapshot" -> "/" + id + "/turns/t/attempts/1";
            case "events" -> "/" + id + "/turns/t/attempts/1/events";
            case "selected-snapshot" -> "/" + id + "/turns/t";
            default -> throw new AssertionError(operation);
        };
    }

    private void changeScopeAfterResponseRead(DeliveryScope scope, Runnable change) {
        when(sources.conversationVisibility()).thenAnswer(call -> scope.projection.conversationVisibility());
        doAnswer(call -> {
            java.util.function.Function<Read, ?> action = call.getArgument(1);
            Object response = action.apply(fixture.db);
            change.run();
            return response;
        }).when(fixture.store).read(any(), any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"list", "detail", "messages", "snapshot", "selected-snapshot"})
    void synchronousHistoryCannotReturnContentRevokedDuringItsRead(String operation) throws Exception {
        String id = scopedHistory();
        var scope = new DeliveryScope();
        changeScopeAfterResponseRead(scope, scope::removeOrders);
        var response = request(client(), get(historyEndpoint(id, operation)), 404);
        assertThat(response).containsEntry("code", ControlError.AI_CONVERSATION_NOT_FOUND.code());
        assertThat(json.writeValueAsString(response)).doesNotContain("Restricted order", "restricted-proposal", "authorized-reply");
    }

    @ParameterizedTest
    @ValueSource(strings = {"list", "detail", "messages", "snapshot", "selected-snapshot"})
    void synchronousHistoryAllowsAnUnrelatedTableToDisappearWithoutRepeatingTheRead(String operation) throws Exception {
        String id = scopedHistory();
        var scope = new DeliveryScope();
        changeScopeAfterResponseRead(scope, () -> scope.tables = List.of(io.tapstate.core.model.TableRef.literal("orders")));
        clearInvocations(fixture.store, fixture.db);
        var response = request(client(), get(historyEndpoint(id, operation)), 200);
        assertThat(json.writeValueAsString(response)).contains(operation.equals("list") || operation.equals("detail")
                ? "Restricted order title" : "restricted-proposal");
        verify(fixture.store, times(1)).read(any(), any());
        verify(scope.artifacts, atMost(2)).resourceInventory("source");
    }

    @Test void freshAuthorizationCannotBorrowTableEvidenceFromADifferentHistoryRow() throws Exception {
        String id = scopedHistory();
        var path = ConversationState.Path.empty();
        fixture.db.append(id, new Turn("legacy", 0, "legacy", json.writeValueAsString(new ConversationState.Question(
                "Restricted legacy question", "legacy", null, "1", path, 1, null, List.of(), null, null))));
        fixture.db.save(id, new Attempt("legacy", "1", 0, json.writeValueAsString(new ConversationState.Run(
                new ConversationState.Basis("tag", "requirements"), "completed", 0, Set.of("src"), "answer", null, 0))));
        fixture.db.select(id, new Turn("t", 1, "question", json.writeValueAsString(new ConversationState.Question(
                "Restricted order question", "digest", "legacy", "1", path, 2, null, List.of(), null, null))));
        var scope = new DeliveryScope();
        scope.tables = null;
        changeScopeAfterResponseRead(scope, () -> scope.tables = List.of(io.tapstate.core.model.TableRef.literal("orders")));
        assertThat(request(client(), get(historyEndpoint(id, "messages")), 404))
                .containsEntry("code", ControlError.AI_CONVERSATION_NOT_FOUND.code());
    }

    @Test void aQueuedEventBatchCannotDiscloseATableRemovedAfterItsInitialSnapshot() throws Exception {
        String id = retainedReply(3);
        var scope = new DeliveryScope();
        when(sources.conversationVisibility()).thenAnswer(call -> scope.projection.conversationVisibility());
        var response = new org.springframework.mock.web.MockHttpServletResponse();
        var body = controller.events("orders", new org.springframework.mock.web.MockHttpServletRequest(), response,
                id, "t", "1", null).getBody();
        scope.removeOrders();
        var output = new java.io.ByteArrayOutputStream();
        assertThatThrownBy(() -> body.writeTo(output)).isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_CONVERSATION_NOT_FOUND));
        assertThat(output.toString(java.nio.charset.StandardCharsets.UTF_8)).isEmpty();
    }

    @Test void eachEventBatchRechecksScopeAfterReadingItsParts() throws Exception {
        String id = retainedReply(66);
        var scope = new DeliveryScope();
        when(sources.conversationVisibility()).thenAnswer(call -> scope.projection.conversationVisibility());
        var pages = new java.util.concurrent.atomic.AtomicInteger();
        doAnswer(call -> {
            long after = call.getArgument(3);
            var rows = java.util.stream.LongStream.rangeClosed(after + 1, Math.min(66, after + 64))
                    .mapToObj(sequence -> new Part("t", "1", sequence, json.writeValueAsString(sequence == 65
                            ? Map.of("type", "data-proposal", "proposalId", "p", "data",
                            Map.of("candidateWizard", Map.of("title", "restricted-proposal")))
                            : Map.of("type", "text-delta", "delta", "authorized-reply-" + sequence)))).toList();
            if (pages.incrementAndGet() == 2) scope.removeOrders();
            return rows;
        }).when(fixture.db).parts(eq(id), eq("t"), eq("1"), anyLong(), anyLong(), eq(64));
        var client = client();
        var start = client.perform(get(ROOT + "/" + id + "/turns/t/attempts/1/events")).andReturn();
        var result = client.perform(asyncDispatch(start)).andReturn();
        var response = result.getResponse();
        assertThat(result.getResolvedException()).isNull();
        assertThat(response.isCommitted()).isTrue();
        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.getContentType()).startsWith("text/event-stream");
        assertThat(response.getContentAsString()).contains("authorized-reply-64")
                .doesNotContain("restricted-proposal", "authorized-reply-66", ControlError.AI_CONVERSATION_NOT_FOUND.code());
        assertThat(pages).hasValue(2);
        verify(scope.artifacts, atMost(4)).resourceInventory("source");
    }

    @Test void aValidEventResumeKeepsItsBatchAndInvalidIdsAreRefusedSynchronously() throws Exception {
        String id = retainedReply(3);
        var scope = new DeliveryScope();
        when(sources.conversationVisibility()).thenAnswer(call -> scope.projection.conversationVisibility());
        var request = new org.springframework.mock.web.MockHttpServletRequest();
        assertThat(request(client(), get(ROOT + "/" + id + "/turns/t/attempts/1/events")
                .header("Last-Event-ID", "other.1.1"), 400))
                .containsEntry("code", ControlError.MALFORMED_REQUEST.code());
        clearInvocations(fixture.db);
        var body = controller.events("orders", request, new org.springframework.mock.web.MockHttpServletResponse(),
                id, "t", "1", "t.1.1").getBody();
        var output = new java.io.ByteArrayOutputStream();
        body.writeTo(output);
        assertThat(output.toString(java.nio.charset.StandardCharsets.UTF_8)).contains("id: t.1.2", "restricted-proposal", "id: t.1.3")
                .doesNotContain("id: t.1.1");
        verify(fixture.db, times(1)).parts(eq(id), eq("t"), eq("1"), anyLong(), anyLong(), eq(64));
    }

    @Test void aReviewedModelBindsTheExactDraftAndRepeatingThePutOnlyReadsItsReceipt() throws Exception {
        var first = client();
        assertThat(request(first, get("/pipelines/orders/ai/capabilities"), 200))
                .containsEntry("persistentConversations", true).containsEntry("protectedApply", true);
        var initial = create(first);
        String path = ROOT + "/" + initial.get("id");
        String proposal = propose(first, path, initial);
        var second = client();
        var fresh = request(second, get(path), 200);
        var mutation = new LinkedHashMap<>(PipelineDraftJson.write(json, draft));
        mutation.put("wizard", AssistantWizardJson.wire(candidate(), AssistantWizardJson.object(mutation.get("wizard"))));
        var review = Map.of("draft", mutation, "draftETag", fresh.get("draftETag"), "expectedVersion", fresh.get("version"));
        var proof = request(second, body(post(proposal + ":review"), review), 200);
        String tag = (String) proof.get("draftETag");
        String token = (String) proof.get("reviewToken");
        assertThat(tag).isEqualTo(initial.get("draftETag"));
        var changed = new LinkedHashMap<>(mutation);
        changed.put("name", "Different model");
        request(second, reviewedPut(tag, token, changed), 412);
        verify(fixture.db, never()).replaceDraft(any());
        when(fixture.db.replaceDraft(any())).thenReturn(PipelineDraftMutation.REPLACED);
        assertThat(request(second, reviewedPut(tag, token, mutation), 200)).containsEntry("revision", 2);
        assertThat(request(first, reviewedPut(tag, token, mutation), 200)).containsEntry("status", "applied");
        assertThat(request(first, get(path + "/actions/apply-model"), 200)).containsEntry("status", "applied")
                .doesNotContainKey("digest");
        verify(fixture.db).replaceDraft(argThat(saved -> saved.revision() == 2
                && "order_documents".equals(saved.wizard().output().config().get("table"))));
        verify(model).proposeBudgeted(any(), anyList(), anyString(), anyMap(), any());
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"review, final", "put, final", "replay, final",
            "review, root", "put, root", "replay, root", "review, related", "put, related", "replay, related"})
    void reviewedProjectionOrderCannotChangeAtReviewSaveOrReplay(String boundary, String location) throws Exception {
        var client = client();
        var initial = create(client);
        String path = ROOT + "/" + initial.get("id");
        var fields = new LinkedHashMap<String, Object>();
        fields.put("id", "$id");
        fields.put("copy", "$id");
        var wizard = new LinkedHashMap<>(AssistantWizardJson.object(PipelineDraftJson.write(json, draft).get("wizard")));
        var tables = List.of("orders", "customers").stream().map(table -> new SchemaReport.Table(table,
                List.of(new SchemaReport.Field("id", "int")), List.of("id"), List.of())).toList();
        when(schemas.findForCurrentConfiguration(eq("src"), any())).thenReturn(Optional.of(new SchemaReport("src", "mysql", tables, 1)));
        projectionAt(wizard, location, fields);
        var candidate = AssistantWizardJson.view(wizard);
        candidate.put("destinationTable", "order_documents");
        var proposal = propose(client, path, initial, candidate);
        var fresh = request(client, get(path), 200);
        var mutation = new LinkedHashMap<>(PipelineDraftJson.write(json, draft));
        mutation.put("wizard", AssistantWizardJson.wire(candidate, AssistantWizardJson.object(mutation.get("wizard"))));
        var reversed = new LinkedHashMap<>(mutation);
        var reversedWizard = new LinkedHashMap<>(AssistantWizardJson.object(mutation.get("wizard")));
        var reverseFields = new LinkedHashMap<String, Object>();
        reverseFields.put("copy", "$id");
        reverseFields.put("id", "$id");
        projectionAt(reversedWizard, location, reverseFields);
        reversed.put("wizard", reversedWizard);
        if (boundary.equals("review")) {
            assertThat(request(client, body(post(proposal + ":review"), Map.of("draft", reversed,
                    "draftETag", fresh.get("draftETag"), "expectedVersion", fresh.get("version"))), 412))
                    .containsEntry("code", ControlError.AI_CONVERSATION_CHANGED.code());
            verify(fixture.db, never()).replaceDraft(any());
            return;
        }
        var proof = request(client, body(post(proposal + ":review"), Map.of("draft", mutation,
                "draftETag", fresh.get("draftETag"), "expectedVersion", fresh.get("version"))), 200);
        String tag = (String) proof.get("draftETag");
        String token = (String) proof.get("reviewToken");
        when(fixture.db.replaceDraft(any())).thenReturn(PipelineDraftMutation.REPLACED);
        if (boundary.equals("put")) {
            assertThat(request(client, reviewedPut(tag, token, reversed), 412))
                    .containsEntry("code", ControlError.AI_CONVERSATION_CHANGED.code());
            verify(fixture.db, never()).replaceDraft(any());
            request(client, get(path + "/actions/apply-model"), 404);
        }
        assertThat(request(client, reviewedPut(tag, token, mutation), 200)).containsEntry("revision", 2);
        var ordinaryOrder = new LinkedHashMap<String, Object>();
        mutation.entrySet().stream().toList().reversed().forEach(e -> ordinaryOrder.put(e.getKey(), e.getValue()));
        var ordinaryWizard = new LinkedHashMap<>(AssistantWizardJson.object(mutation.get("wizard")));
        var ordinaryOutput = new LinkedHashMap<>(AssistantWizardJson.object(ordinaryWizard.get("output")));
        var ordinaryConfig = new LinkedHashMap<String, Object>();
        AssistantWizardJson.object(ordinaryOutput.get("config")).entrySet().stream().toList().reversed()
                .forEach(e -> ordinaryConfig.put(e.getKey(), e.getValue()));
        ordinaryOutput.put("config", ordinaryConfig);
        ordinaryWizard.put("output", ordinaryOutput);
        ordinaryOrder.put("wizard", ordinaryWizard);
        assertThat(request(client, reviewedPut(tag, token, ordinaryOrder), 200)).containsEntry("status", "applied");
        if (boundary.equals("replay")) {
            assertThat(request(client, reviewedPut(tag, token, reversed), 409))
                    .containsEntry("code", ControlError.AI_CONVERSATION_CONFLICT.code());
        }
        verify(fixture.db, times(1)).replaceDraft(argThat(saved -> {
            var transforms = switch (location) {
                case "root" -> saved.wizard().root().preTransforms();
                case "related" -> saved.wizard().related().getFirst().preTransforms();
                default -> saved.wizard().transforms();
            };
            return new ArrayList<>(transforms.getFirst().fields().keySet()).equals(List.of("id", "copy"));
        }));
    }

    private void projectionAt(Map<String, Object> wizard, String location, Map<String, Object> fields) {
        var transforms = List.of(Map.of("id", "project", "type", "map", "fields", fields));
        switch (location) {
            case "root" -> {
                var root = new LinkedHashMap<>(AssistantWizardJson.object(wizard.get("root")));
                root.put("preTransforms", transforms);
                wizard.put("root", root);
            }
            case "related" -> wizard.put("related", List.of(Map.of("id", "customer", "parentId", "root",
                    "sourceId", "src", "table", "customers", "preTransforms", transforms,
                    "relation", Map.of("shape", "object", "path", "customer", "key", List.of("id"),
                            "on", List.of(Map.of("childField", "id", "parentField", "id"))))));
            default -> wizard.put("transforms", transforms);
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
            "src, beforeReview", "dst, beforeReview", "unrelated, beforeReview",
            "src, beforePut", "dst, beforePut", "unrelated, beforePut",
            "src, duringValidation", "dst, duringValidation", "unrelated, duringValidation"
    })
    void reviewedSaveBindsOnlyTheSourcesWhoseSchemaWasValidated(String replaced, String phase) throws Exception {
        var client = client();
        var initial = create(client);
        String path = ROOT + "/" + initial.get("id");
        var scope = new DeliveryScope();
        var connections = new HashMap<String, String>();
        when(scope.artifacts.resourceInventory("source")).thenAnswer(call -> {
            var resources = List.of("src", "dst", "unrelated").stream().map(id -> {
                var resource = new io.tapstate.core.model.SourceResource(id, null, id.equals("dst") ? "mongodb" : "mysql",
                        Map.of("host", connections.getOrDefault(id, "original")), null, scope.tables, null, null);
                return new StoredResource(resource, io.tapstate.core.model.canonical.CanonicalHash.of(resource));
            }).toList();
            return new ArtifactQueryService.ResourceInventory(resources, Optional.empty(), Optional.empty(), Set.of());
        });
        when(sources.conversationVisibility()).thenAnswer(call -> scope.projection.conversationVisibility());
        var proposal = propose(client, path, initial);
        var fresh = request(client, get(path), 200);
        var mutation = new LinkedHashMap<>(PipelineDraftJson.write(json, draft));
        mutation.put("wizard", AssistantWizardJson.wire(candidate(), AssistantWizardJson.object(mutation.get("wizard"))));
        var review = Map.of("draft", mutation, "draftETag", fresh.get("draftETag"), "expectedVersion", fresh.get("version"));
        if ("beforeReview".equals(phase)) {
            connections.put(replaced, "other-database");
            if (!replaced.equals("unrelated")) {
                assertThat(request(client, body(post(proposal + ":review"), review), 412))
                        .containsEntry("code", ControlError.AI_CONVERSATION_CHANGED.code())
                        .doesNotContainKey("reviewToken");
                verify(fixture.db, never()).replaceDraft(any());
                return;
            }
        }
        var proof = request(client, body(post(proposal + ":review"), review), 200);
        if ("beforePut".equals(phase)) {
            connections.put(replaced, "other-database");
        } else if ("duringValidation".equals(phase)) {
            var orders = schemas.findForCurrentConfiguration("src", null);
            when(schemas.findForCurrentConfiguration(eq("src"), any())).thenAnswer(call -> {
                // The read returns the old schema while an independent write keeps the same ID and table.
                connections.put(replaced, "other-database");
                return orders;
            });
        }
        when(fixture.db.replaceDraft(any())).thenReturn(PipelineDraftMutation.REPLACED);
        var put = reviewedPut((String) proof.get("draftETag"), (String) proof.get("reviewToken"), mutation);
        if (replaced.equals("unrelated")) {
            assertThat(request(client, put, 200)).containsEntry("revision", 2);
        } else {
            assertThat(request(client, put, 412)).containsEntry("code", ControlError.AI_CONVERSATION_CHANGED.code());
            verify(fixture.db, never()).replaceDraft(any());
            request(client, get(path + "/actions/apply-model"), 404);
        }
        assertThat(connections).containsKey(replaced);
    }

    private MockHttpServletRequestBuilder reviewedPut(String tag, String token, Map<String, Object> document) {
        return body(put("/pipelines/orders/draft").header("If-Match", tag)
                .header("X-AI-Review", token).header("X-AI-Action-Key", "apply-model"), document);
    }

    private MockHttpServletRequestBuilder reviewedCustomerUpdate(MockMvc client, String path, Map<String,Object> initial,
                                                                  List<PipelineDraft.Transform> transforms) throws Exception {
        return reviewedCustomerUpdate(client, path, initial, transforms, () -> {}, 200);
    }

    private MockHttpServletRequestBuilder reviewedCustomerUpdate(MockMvc client, String path, Map<String,Object> initial,
            List<PipelineDraft.Transform> transforms, Runnable beforeReview, int reviewStatus) throws Exception {
        var relation = new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("id", "customer_id")),
                PipelineDraft.Shape.OBJECT, "customer", List.of("id"), List.of());
        var child = new PipelineDraft.Related("customer", "root", "src", "customers", relation, List.of());
        var wizard = new PipelineDraft.Wizard(draft.wizard().root(), List.of(child), transforms,
                new PipelineDraft.Output("atlas", Map.of("sourceId", "dst", "table", "order_documents", "writeMode", "upsert")));
        var proposed = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.WIZARD, "Orders", null, null,
                wizard, null, null, null, draft.createdAt(), draft.updatedAt(), "author");
        var candidate = AssistantWizardJson.view(AssistantWizardJson.object(PipelineDraftJson.write(json, proposed).get("wizard")));
        var proposal = propose(client, path, initial, candidate);
        var mutation = new LinkedHashMap<>(PipelineDraftJson.write(json, draft));
        mutation.put("wizard", AssistantWizardJson.wire(candidate, AssistantWizardJson.object(mutation.get("wizard"))));
        var fresh = request(client, get(path), 200);
        var review = Map.of("draft", mutation, "draftETag", fresh.get("draftETag"), "expectedVersion", fresh.get("version"));
        beforeReview.run();
        var proof = request(client, body(post(proposal + ":review"), review), reviewStatus);
        if (reviewStatus != 200) {
            assertThat(proof).containsEntry("code", ControlError.AI_CONVERSATION_CHANGED.code()).doesNotContainKey("reviewToken");
            return null;
        }
        return reviewedPut((String) proof.get("draftETag"), (String) proof.get("reviewToken"), mutation);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void losingARenamedRootColumnAfterReviewInvalidatesTheSave(boolean beforeReview) throws Exception {
        var client = client();
        var initial = create(client);
        String path = ROOT + "/" + initial.get("id");
        var id = new SchemaReport.Field("id", "int");
        var customer = new SchemaReport.Field("customer_id", "int");
        var keys = List.of("id");
        var orders = new SchemaReport.Table("orders", List.of(id, customer, new SchemaReport.Field("total", "int")), keys, List.of());
        var customers = new SchemaReport.Table("customers", List.of(id), keys, List.of());
        when(schemas.findForCurrentConfiguration(eq("src"), any())).thenReturn(Optional.of(
                new SchemaReport("src", "mysql", List.of(orders, customers), 1)));
        var rename = new PipelineDraft.Transform("rename", "map", Map.of("grand_total", "$total"));
        var withoutTotal = new SchemaReport.Table("orders", List.of(id, customer), keys, List.of());
        Runnable withdraw = () -> when(schemas.findForCurrentConfiguration(eq("src"), any())).thenReturn(Optional.of(
                new SchemaReport("src", "mysql", List.of(withoutTotal, customers), 2)));
        var put = reviewedCustomerUpdate(client, path, initial, List.of(rename),
                beforeReview ? withdraw : () -> {}, beforeReview ? 412 : 200);
        if (beforeReview) {
            var refinement = submission(request(client, get(path), 200), "refine");
            refinement.put("text", "Keep the rename and the existing customer fields.");
            assertThat(send(client, path, refinement)).contains(ControlError.AI_CONVERSATION_CHANGED.code())
                    .doesNotContain("data-proposal");
            verify(model, times(1)).proposeBudgeted(any(), anyList(), anyString(), anyMap(), any());
            verify(fixture.db, never()).replaceDraft(any());
            return;
        }
        withdraw.run();
        when(fixture.db.replaceDraft(any())).thenReturn(PipelineDraftMutation.REPLACED);
        assertThat(request(client, put, 412)).containsEntry("code", ControlError.AI_CONVERSATION_CHANGED.code());
        verify(fixture.db, never()).replaceDraft(any());
        request(client, get(path + "/actions/apply-model"), 404);
    }

    @ParameterizedTest
    @ValueSource(strings = {"source", "table"})
    void anIncompleteSavedRootDoesNotBreakACompletedProposal(String missing) throws Exception {
        var id = new SchemaReport.Field("id", "int");
        var orders = new SchemaReport.Table("orders", List.of(id, new SchemaReport.Field("customer_id", "int")),
                List.of("id"), List.of());
        var customers = new SchemaReport.Table("customers", List.of(id), List.of("id"), List.of());
        when(schemas.findForCurrentConfiguration(eq("src"), any())).thenReturn(Optional.of(
                new SchemaReport("src", "mysql", List.of(orders, customers), 1)));
        var relation = new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("id", "customer_id")),
                PipelineDraft.Shape.OBJECT, "customer", List.of("id"), List.of());
        var child = new PipelineDraft.Related("customer", "root", "src", "customers", relation, List.of());
        var prior = draft.wizard().root();
        var incompleteRoot = new PipelineDraft.Root(prior.id(), missing.equals("source") ? null : prior.sourceId(),
                missing.equals("table") ? null : prior.table(), prior.key(), prior.preTransforms());
        var incomplete = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.WIZARD, "Orders", null, null,
                new PipelineDraft.Wizard(incompleteRoot, List.of(child), List.of(), draft.wizard().output()),
                null, null, null, draft.createdAt(), draft.updatedAt(), "author");
        when(drafts.get("orders")).thenReturn(Optional.of(incomplete));
        var proposed = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.WIZARD, "Orders", null, null,
                new PipelineDraft.Wizard(prior, List.of(child), List.of(), draft.wizard().output()),
                null, null, null, draft.createdAt(), draft.updatedAt(), "author");
        var view = AssistantWizardJson.view(AssistantWizardJson.object(PipelineDraftJson.write(json, proposed).get("wizard")));
        view.put("destinationTable", "order_documents");
        var browser = client();
        var head = create(browser);
        propose(browser, ROOT + "/" + head.get("id"), head, view);
        verify(fixture.db, never()).replaceDraft(any());
    }

    @Test void wideOutputReviewDoesNotDependOnTheSizeOfTheBeforeAndAfterDisplay() throws Exception {
        var client = client();
        var initial = create(client);
        String path = ROOT + "/" + initial.get("id");
        var id = new SchemaReport.Field("id", "int");
        var fields = new java.util.ArrayList<>(List.of(id));
        for (int i = 0; i < 95; i++) fields.add(new SchemaReport.Field("field_" + i + "_" + "x".repeat(90), "string"));
        var orders = new SchemaReport.Table("orders", List.of(id, new SchemaReport.Field("customer_id", "int")),
                List.of("id"), List.of());
        var customers = new SchemaReport.Table("customers", fields, List.of("id"), List.of());
        when(schemas.findForCurrentConfiguration(eq("src"), any())).thenReturn(Optional.of(
                new SchemaReport("src", "mysql", List.of(orders, customers), 1)));
        var put = reviewedCustomerUpdate(client, path, initial, List.of());
        when(fixture.db.replaceDraft(any())).thenReturn(PipelineDraftMutation.REPLACED);
        assertThat(request(client, put, 200)).containsEntry("revision", 2);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 99})
    void losingAProjectedColumnAfterReviewInvalidatesTheSave(int extraFields) throws Exception {
        var client = client();
        var initial = create(client);
        String path = ROOT + "/" + initial.get("id");
        var id = new SchemaReport.Field("id", "int");
        var name = new SchemaReport.Field("name", "string");
        var phone = new SchemaReport.Field("phone", "string");
        var orders = new SchemaReport.Table("orders", List.of(id, new SchemaReport.Field("customer_id", "int")),
                List.of("id"), List.of());
        var fields = new ArrayList<>(List.of(id, name));
        for (int i = 0; i < extraFields; i++) fields.add(new SchemaReport.Field("field_" + i, "string"));
        var original = new ArrayList<>(fields);
        original.add(phone);
        var customers = new SchemaReport.Table("customers", original, List.of("id"), List.of());
        when(schemas.findForCurrentConfiguration(eq("src"), any())).thenReturn(Optional.of(
                new SchemaReport("src", "mysql", List.of(orders, customers), 1)));
        var project = new PipelineDraft.Transform("project", "map", Map.of("customer",
                "=has(after.customer) ? {'name': after.customer.name, 'phone': after.customer.phone} : dyn(null)"));
        var put = reviewedCustomerUpdate(client, path, initial, List.of(project));
        var withoutPhone = new SchemaReport.Table("customers", fields, List.of("id"), List.of());
        when(schemas.findForCurrentConfiguration(eq("src"), any())).thenReturn(Optional.of(
                new SchemaReport("src", "mysql", List.of(orders, withoutPhone), 2)));
        when(fixture.db.replaceDraft(any())).thenReturn(PipelineDraftMutation.REPLACED);
        assertThat(request(client, put, 412)).containsEntry("code", ControlError.AI_CONVERSATION_CHANGED.code());
        verify(fixture.db, never()).replaceDraft(any());
        request(client, get(path + "/actions/apply-model"), 404);
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void losingOneTableAfterProposalMakesReviewAndProtectedSaveStale(boolean save) throws Exception {
        var client = client();
        var initial = create(client);
        String path = ROOT + "/" + initial.get("id");
        var orders = schemas.findForCurrentConfiguration("src", null).orElseThrow().tables().getFirst();
        var customers = new SchemaReport.Table("customers", List.of(new SchemaReport.Field("id", "int")),
                List.of("id"), List.of());
        when(schemas.findForCurrentConfiguration(eq("src"), any())).thenReturn(Optional.of(
                new SchemaReport("src", "mysql", List.of(orders, customers), 1)));
        String proposal = propose(client, path, initial);
        var fresh = request(client, get(path), 200);
        var mutation = new LinkedHashMap<>(PipelineDraftJson.write(json, draft));
        mutation.put("wizard", AssistantWizardJson.wire(candidate(), AssistantWizardJson.object(mutation.get("wizard"))));
        var review = Map.of("draft", mutation, "draftETag", fresh.get("draftETag"), "expectedVersion", fresh.get("version"));
        var operation = body(post(proposal + ":review"), review);
        if (save) {
            var proof = request(client, operation, 200);
            operation = reviewedPut((String) proof.get("draftETag"), (String) proof.get("reviewToken"), mutation);
        }
        when(schemas.findForCurrentConfiguration(eq("src"), any())).thenReturn(Optional.of(
                new SchemaReport("src", "mysql", List.of(customers), 2)));
        assertThat(request(client, operation, 412)).containsEntry("code", ControlError.AI_CONVERSATION_CHANGED.code());
        verify(fixture.db, never()).replaceDraft(any());
        request(client, get(path + "/actions/apply-model"), 404);
    }

    @Test void losingARejectedProposalsOptionalTableDoesNotHideTheCurrentReply() throws Exception {
        var client = client();
        var initial = create(client);
        String path = ROOT + "/" + initial.get("id");
        var orders = schemas.findForCurrentConfiguration("src", null).orElseThrow().tables().getFirst();
        var audit = new SchemaReport.Table("audit", List.of(new SchemaReport.Field("event", "int")), List.of(), List.of());
        when(schemas.findForCurrentConfiguration(eq("src"), any())).thenReturn(Optional.of(
                new SchemaReport("src", "mysql", List.of(orders, audit), 1)));
        String proposal = propose(client, path, initial);
        var fresh = request(client, get(path), 200);
        request(client, body(post(proposal + ":reject"),
                Map.of("expectedVersion", fresh.get("version"), "actionKey", "dismiss")), 204);
        doAnswer(call -> {
            call.getArgument(4, AiProviderClient.Output.class).accept("OrderIds.");
            return Optional.empty();
        }).when(model).proposeBudgeted(any(), anyList(), anyString(), anyMap(), any());
        var narrow = submission(request(client, get(path), 200), "narrow");
        narrow.put("references", List.of(Map.of("sourceId", "src", "table", "orders")));
        assertThat(send(client, path, narrow)).contains("OrderIds.", "completed");
        restrictOrdersSource(List.of(io.tapstate.core.model.TableRef.literal("orders")));
        var resumed = client();
        var latest = request(resumed, get(path), 200);
        assertThat(latest).containsKey("generation").containsEntry("nextAction", "none").doesNotContainKey("proposal");
        var listed = AssistantWizardJson.object(AssistantWizardJson.list(request(resumed, get(ROOT), 200).get("items")).getFirst());
        assertThat(listed).containsKey("generation").containsEntry("nextAction", "none").doesNotContainKey("proposal");
        assertThat(request(resumed, get(path + "/messages"), 200).toString())
                .contains("OrderIds.", "unavailable").doesNotContain("One document per", "data-proposal");
        verify(fixture.db, never()).replaceDraft(any());
    }

    @Test void rejectionIsIdempotentAcrossClientsAndNeverMutatesTheDraft() throws Exception {
        var first = client();
        var head = create(first);
        String path = ROOT + "/" + head.get("id");
        String proposal = propose(first, path, head);
        var fresh = request(first, get(path), 200);
        var rejection = Map.of("expectedVersion", fresh.get("version"), "actionKey", "dismiss");
        request(first, body(post(proposal + ":reject"), rejection), 204);
        request(client(), body(post(proposal + ":reject"), rejection), 204);
        var receipt = request(first, get(path + "/actions/dismiss"), 200);
        assertThat(receipt).containsEntry("status", "rejected").doesNotContainKey("digest");
        var generation = AssistantWizardJson.object(fresh.get("generation"));
        assertThat(request(first, body(post(path + "/turns/" + generation.get("turnId") + ":retry"),
                Map.of("actionKey", "dismiss", "expectedAttempt", "1", "expectedVersion", fresh.get("version"))), 409))
                .containsEntry("code", ControlError.AI_CONVERSATION_CONFLICT.code());
        assertThat(request(first, get(path), 200)).containsEntry("nextAction", "none");
        verify(fixture.db, never()).replaceDraft(any());
    }

    private void blankWizard(String... sourceIds) {
        var wizard = new PipelineDraft.Wizard(null, List.of(), List.of(), draft.wizard().output());
        var blank = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.WIZARD, "Orders", null, null, wizard,
                null, null, null, draft.createdAt(), draft.updatedAt(), "author");
        when(drafts.get("orders")).thenReturn(Optional.of(blank));
        when(sources.list()).thenReturn(Arrays.stream(sourceIds).map(id ->
                new SourceView(id, null, "mysql", Map.of(), List.of(), null, null, null, null, null, id)).toList());
    }

    private String send(MockMvc client, String path, Map<String, Object> input) throws Exception {
        var submitted = request(client, body(post(path + "/turns"), input), 202);
        return stream(client, path + "/turns/" + submitted.get("turnId"), null);
    }

    @Test void anExplicitSourceSurvivesAPlainAnswerButDoesNotCrossAnEarlierBranchPoint() throws Exception {
        blankWizard("src", "alternate");
        enableModel();
        var inventories = new ArrayList<String>();
        when(model.proposeBudgeted(any(), anyList(), anyString(), anyMap(), any())).thenAnswer(call -> {
            Map<String, Object> context = call.getArgument(3);
            inventories.add(json.writeValueAsString(context.get("sources")));
            String prompt = call.getArgument(2);
            var output = call.getArgument(4, AiProviderClient.Output.class);
            if (prompt.equals("Use these orders")) {
                output.accept("I will use the selected source.");
                return Optional.empty();
            }
            output.accept("One document per order.");
            return Optional.of(candidate());
        });
        var client = client();
        var initial = create(client);
        String path = ROOT + "/" + initial.get("id");
        assertThat(send(client, path, submission(initial, "ask")))
                .contains("ambiguous-table", "src", "alternate").doesNotContain("data-proposal");
        var waiting = request(client, get(path), 200);
        var choice = submission(waiting, "select");
        choice.put("text", "Use these orders");
        choice.put("references", List.of(Map.of("sourceId", "src", "table", "orders")));
        var accepted = request(client, body(post(path + "/turns"), choice), 202);
        assertThat(stream(client, path + "/turns/" + accepted.get("turnId"), null)).contains("completed");
        var resumed = request(client(), get(path), 200);
        assertThat(resumed).containsEntry("nextAction", "none").doesNotContainKey("clarificationTurnId");
        assertThat(send(client, path, submission(resumed, "continue")))
                .contains("data-proposal").doesNotContain("ambiguous-table");
        assertThat(inventories.getLast()).contains("src", "orders").doesNotContain("alternate");
        var edit = submission(request(client, get(path), 200), "edit");
        edit.put("editedTurnId", accepted.get("turnId"));
        edit.put("parentTurnId", waiting.get("clarificationTurnId"));
        assertThat(send(client, path, edit)).contains("ambiguous-table").doesNotContain("data-proposal");
        assertThat(inventories.getLast()).contains("alternate");
        assertThat(request(client, get(path + "/messages"), 200).toString()).doesNotContain("I will use the selected source.");
        verify(fixture.db, never()).replaceDraft(any());
    }

    @Test void aNewSelectionDoesNotAnswerTheEarlierClarificationAgain() throws Exception {
        blankWizard("src", "alternate");
        var orders = new SchemaReport.Table("orders", List.of(new SchemaReport.Field("id", "int")), List.of("id"), List.of());
        var customers = new SchemaReport.Table("customers", List.of(new SchemaReport.Field("id", "int")), List.of("id"), List.of());
        when(schemas.findForCurrentConfiguration(eq("src"), any())).thenReturn(Optional.of(new SchemaReport("src", "mysql", List.of(orders, customers), 1)));
        enableModel();
        var inventories = new ArrayList<String>();
        when(model.proposeBudgeted(any(), anyList(), anyString(), anyMap(), any())).thenAnswer(call -> {
            Map<String, Object> context = call.getArgument(3);
            inventories.add(json.writeValueAsString(context.get("sources")));
            if (inventories.size() == 1) return Optional.of(candidate());
            call.getArgument(4, AiProviderClient.Output.class).accept("Using that source.");
            return Optional.empty();
        });
        var client = client();
        var initial = create(client);
        String path = ROOT + "/" + initial.get("id");
        assertThat(send(client, path, submission(initial, "ask"))).contains("ambiguous-table");
        for (String table : List.of("orders", "customers")) {
            var selection = submission(request(client, get(path), 200), table);
            selection.put("text", "Use " + table);
            selection.put("references", List.of(Map.of("sourceId", "src", "table", table)));
            assertThat(send(client, path, selection)).contains("Using that ", "completed");
        }
        assertThat(inventories.getLast()).contains("orders", "customers").doesNotContain("alternate");
        var reopened = client();
        assertThat(send(reopened, path, submission(request(reopened, get(path), 200), "continue"))).contains("Using that ", "completed");
        assertThat(inventories.getLast()).contains("orders", "customers").doesNotContain("alternate");
        verify(fixture.db, never()).replaceDraft(any());
    }

    @Test void anAnsweredAmbiguityRetainsCompanionTablesOnPlainContinuation() throws Exception {
        blankWizard("src", "alternate");
        var tables = List.of("orders", "order_items").stream()
                .map(table -> new SchemaReport.Table(table, List.of(new SchemaReport.Field("id", "int")), List.of("id"), List.of())).toList();
        when(schemas.findForCurrentConfiguration(eq("src"), any())).thenReturn(Optional.of(new SchemaReport("src", "mysql", tables, 1)));
        enableModel();
        var contexts = new ArrayList<Map<String, Object>>();
        when(model.proposeBudgeted(any(), anyList(), anyString(), anyMap(), any())).thenAnswer(call -> {
            contexts.add(call.getArgument(3));
            if (contexts.size() == 1) {
                var combined = candidate();
                combined.put("transforms", List.of(Map.of("id", "merge", "name", "union", "type", "union",
                        "enabled", true, "config", Map.of("union", Map.of("from", List.of("src.order_items"))))));
                return Optional.of(combined);
            }
            call.getArgument(4, AiProviderClient.Output.class).accept("I will retain both tables.");
            return Optional.empty();
        });
        var first = client();
        var head = create(first);
        String path = ROOT + "/" + head.get("id");
        assertThat(send(first, path, submission(head, "ask"))).contains("ambiguous-table", "companionTables", "order_items");
        var selection = submission(request(first, get(path), 200), "choose");
        selection.put("references", List.of(Map.of("sourceId", "src", "table", "orders")));
        assertThat(send(first, path, selection)).contains("I will retain both ", "completed");
        var reopened = client();
        assertThat(send(reopened, path, submission(request(reopened, get(path), 200), "continue")))
                .contains("I will retain both ", "completed").doesNotContain(ControlError.AI_CONVERSATION_CHANGED.code());
        assertThat(contexts).hasSize(3);
        assertThat(contexts.getLast().get("sources").toString()).contains("orders", "order_items").doesNotContain("alternate");
        var authorized = request(reopened, get(path), 200);
        restrictOrdersSource(List.of(io.tapstate.core.model.TableRef.literal("order_items")));
        assertThat(request(reopened, get(path), 200)).doesNotContainKey("generation");
        request(reopened, body(post(path + "/turns"), submission(authorized, "revoked")), 404);
        assertThat(contexts).hasSize(3);
        verify(fixture.db, never()).replaceDraft(any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void addingASecondOrdersSourceRetainsTheConfirmedRootThroughReview(boolean textOnly) throws Exception {
        blankWizard("src", "alternate");
        enableModel();
        var combined = candidate();
        combined.put("transforms", List.of(Map.of("id", "merge", "name", "union", "type", "union",
                "enabled", true, "config", Map.of("union", Map.of("from", List.of("alternate.orders"))))));
        var first = when(model.proposeBudgeted(any(), anyList(), anyString(), anyMap(), any()))
                .thenReturn(Optional.of(candidate()));
        if (textOnly) first = first.thenAnswer(call -> {
            call.getArgument(4, AiProviderClient.Output.class).accept("The alternate source also has orders.");
            return Optional.empty();
        });
        first.thenReturn(Optional.of(combined));
        var client = client();
        var head = create(client);
        var path = ROOT + "/" + head.get("id");
        for (String source : List.of("src", "alternate")) {
            var input = submission(head, source);
            input.put("text", source.equals("src") ? "Use these orders" : "Union with the other orders");
            input.put("references", List.of(Map.of("sourceId", source, "table", "orders")));
            if (textOnly && source.equals("alternate")) {
                assertThat(send(client, path, input)).contains("completed").doesNotContain("data-proposal");
                client = client();
                input = submission(request(client, get(path), 200), "combine");
                input.put("text", "Now combine the two tables.");
            }
            assertThat(send(client, path, input)).as(source).contains("data-proposal").doesNotContain("ambiguous-table");
            head = request(client, get(path), 200);
        }
        var proposal = AssistantWizardJson.object(head.get("proposal")).get("id");
        var mutation = new LinkedHashMap<>(PipelineDraftJson.write(json, drafts.get("orders").orElseThrow()));
        mutation.put("wizard", AssistantWizardJson.wire(combined, AssistantWizardJson.object(mutation.get("wizard"))));
        var review = Map.of("draft", mutation, "draftETag", head.get("draftETag"), "expectedVersion", head.get("version"));
        request(client, body(post(path + "/proposals/" + proposal + ":review"), review), 200);
        verify(fixture.db, never()).replaceDraft(any());
    }

    @Test void initialTableReferenceSurvivesReopeningOnlyOnItsOwnBranch() throws Exception {
        blankWizard("src", "alternate", "other", "last");
        enableModel();
        var inventory = new ArrayList<String>();
        when(model.proposeBudgeted(any(), anyList(), anyString(), anyMap(), any())).thenAnswer(call -> {
            Map<String, Object> context = call.getArgument(3);
            inventory.add(json.writeValueAsString(context.get("sources")));
            if (inventory.size() == 1) {
                call.getArgument(4, AiProviderClient.Output.class).accept("Orders are keyed by id.");
                return Optional.empty();
            }
            return Optional.of(candidate());
        });
        var first = client();
        var head = create(first);
        String path = ROOT + "/" + head.get("id");
        var ask = submission(head, "explicit");
        ask.put("text", "Explain this table");
        ask.put("references", List.of(Map.of("sourceId", "src", "table", "orders")));
        var turn = request(first, body(post(path + "/turns"), ask), 202);
        assertThat(stream(first, path + "/turns/" + turn.get("turnId"), null)).contains("Orders are keyed by ", "id.", "completed");
        var reopened = client();
        assertThat(send(reopened, path, submission(request(reopened, get(path), 200), "design")))
                .contains("data-proposal").doesNotContain("select-tables");
        assertThat(inventory.getLast()).contains("src", "orders").doesNotContain("alternate");
        var edit = submission(request(reopened, get(path), 200), "edit-first");
        edit.put("editedTurnId", turn.get("turnId"));
        assertThat(send(reopened, path, edit)).contains("select-tables").doesNotContain("data-proposal");
        assertThat(inventory).hasSize(2);
        verify(fixture.db, never()).replaceDraft(any());
    }

    @Test void draftChangedDuringGenerationExplainsTheConflictOnDeliveryAndReopen() throws Exception {
        enableModel();
        var replacement = new PipelineDraft("orders", 1, 2, PipelineDraft.Mode.WIZARD, "Orders", null, null,
                draft.wizard(), null, null, null, draft.createdAt(), draft.updatedAt(), "author");
        when(model.proposeBudgeted(any(), anyList(), anyString(), anyMap(), any())).thenAnswer(call -> {
            when(drafts.get("orders")).thenReturn(Optional.of(replacement));
            return Optional.of(candidate());
        });
        var first = client();
        var head = create(first);
        String path = ROOT + "/" + head.get("id");
        var submitted = request(first, body(post(path + "/turns"), submission(head, "concurrent-save")), 202);
        String turn = path + "/turns/" + submitted.get("turnId");
        var code = PipelineDraftError.REVISION_CONFLICT.code();
        var catalog = io.tapstate.messages.MessageCatalog.bundled();
        var params = Map.<String,Object>of("id", "orders");
        var english = catalog.render(code, params, Locale.ENGLISH);
        assertThat(stream(first, turn, null)).contains("failed", code, english.message(), english.solution())
                .doesNotContain("data-proposal", "{id}");
        var chinese = catalog.render(code, params, Locale.SIMPLIFIED_CHINESE);
        for (var endpoint : List.of(turn + "/attempts/1", path + "/messages")) {
            var reply = request(client(), get(endpoint).header("Accept-Language", "zh-CN"), 200);
            assertThat(reply.toString()).contains("failed", code, chinese.message(), chinese.solution())
                    .doesNotContain("data-proposal", "{id}");
        }
        verify(fixture.db, never()).replaceDraft(any());
    }

    @Test void invalidSavedWizardReportsOnlyTheSafeReasonAcrossDeliveryAndReopen() throws Exception {
        enableModel();
        var projection = new PipelineDraft.Transform("project", "map", Map.of("password", "=after.private_payload"));
        var wizard = new PipelineDraft.Wizard(draft.wizard().root(), List.of(), List.of(projection), draft.wizard().output());
        var unsafe = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.WIZARD, "Orders", null, null, wizard,
                null, null, null, draft.createdAt(), draft.updatedAt(), "author");
        when(drafts.get("orders")).thenReturn(Optional.of(unsafe));
        var first = client();
        var head = create(first);
        String path = ROOT + "/" + head.get("id");
        var submitted = request(first, body(post(path + "/turns"), submission(head, "invalid-wizard")), 202);
        String turn = path + "/turns/" + submitted.get("turnId");
        var catalog = io.tapstate.messages.MessageCatalog.bundled();
        var code = ControlError.MALFORMED_REQUEST.code();
        var params = Map.<String,Object>of("reason", "invalid conversation input");
        var stream = stream(first, turn, null);
        var locale = java.util.Locale.SIMPLIFIED_CHINESE;
        for (var endpoint : List.of(turn + "/attempts/1", path + "/messages")) {
            var reply = request(client(), get(endpoint).header("Accept-Language", "zh-CN"), 200).toString();
            assertThat(reply).contains("failed", code, "params", catalog.render(code, params, locale).message())
                    .doesNotContain("password", "private_payload", "{reason}");
        }
        assertThat(stream).contains("failed", code, "params", catalog.render(code, params, java.util.Locale.ENGLISH).message())
                .doesNotContain("password", "private_payload", "{reason}");
        verifyNoInteractions(model);
    }

    @Test void unsafeProviderOutputLeavesOnlyTheProviderDiagnosticInStreamAndReplay() throws Exception {
        enableModel();
        when(model.proposeBudgeted(any(), anyList(), anyString(), anyMap(), any())).thenAnswer(call -> {
            var out = call.getArgument(4, AiProviderClient.Output.class);
            out.accept("safe ".repeat(240) + "redis://:private-output");
            out.accept("@host/0");
            return Optional.empty();
        });
        var first = client();
        var head = create(first);
        String path = ROOT + "/" + head.get("id");
        var submitted = request(first, body(post(path + "/turns"), submission(head, "unsafe")), 202);
        String turn = path + "/turns/" + submitted.get("turnId");
        String stream = stream(first, turn, null);
        String replay = request(client(), get(turn + "/attempts/1"), 200).toString();
        for (String reply : List.of(stream, replay)) {
            assertThat(reply).contains("failed", ControlError.AI_PROVIDER_FAILED.code())
                    .doesNotContain("private-output", ControlError.MALFORMED_REQUEST.code());
        }
        assertThat(request(first, get(path + "/messages"), 200).toString()).doesNotContain("private-output");
    }

    @Test void largeInventoryAsksBeforeDispatchAndInvalidCandidatesKeepTheOriginalGoal() throws Exception {
        blankWizard("src", "alternate", "other", "last");
        enableModel();
        var first = client();
        var head = create(first);
        String path = ROOT + "/" + head.get("id");
        assertThat(send(first, path, submission(head, "ask"))).contains("select-tables");
        verifyNoInteractions(model);
        var contexts = new ArrayList<Map<String, Object>>();
        when(model.proposeBudgeted(any(), anyList(), anyString(), anyMap(), any())).thenAnswer(call -> {
            contexts.add(call.getArgument(3));
            var view = candidate();
            if (contexts.size() == 1) view.put("destinationSourceId", "unavailable");
            return Optional.of(view);
        });
        var selection = submission(request(first, get(path), 200), "choose");
        selection.put("text", "Use the selected order table");
        selection.put("references", List.of(Map.of("sourceId", "src", "table", "orders")));
        assertThat(send(first, path, selection)).contains("needs-input", "diagnostics").doesNotContain("data-proposal");
        var correction = submission(request(first, get(path), 200), "correction");
        correction.put("text", "Keep the original destination");
        assertThat(send(first, path, correction)).contains("data-proposal");
        var clarification = AssistantWizardJson.object(contexts.getLast().get("necessaryClarification"));
        assertThat(clarification).containsEntry("originalRequest", "Design one record per order")
                .containsEntry("text", "Use the selected order table");
        assertThat(contexts.getLast().get("sources").toString()).doesNotContain("alternate", "other");
        verify(fixture.db, never()).replaceDraft(any());
    }

    @Test void correctionAfterInvalidDesignRetainsItsAddedTableAndDiagnosticsAcrossReopen() throws Exception {
        blankWizard("src", "alternate", "other", "last");
        var tables = List.of("orders", "customers", "payments").stream()
                .map(table -> new SchemaReport.Table(table, List.of(new SchemaReport.Field("id", "int")), List.of("id"), List.of())).toList();
        when(schemas.findForCurrentConfiguration(eq("src"), any())).thenReturn(Optional.of(new SchemaReport("src", "mysql", tables, 1)));
        enableModel();
        var contexts = new ArrayList<Map<String, Object>>();
        when(model.proposeBudgeted(any(), anyList(), anyString(), anyMap(), any())).thenAnswer(call -> {
            contexts.add(call.getArgument(3));
            if (contexts.size() == 1) {
                var invalid = candidate();
                invalid.put("destinationSourceId", "unavailable");
                return Optional.of(invalid);
            }
            call.getArgument(4, AiProviderClient.Output.class).accept("I will use those tables.");
            return Optional.empty();
        });
        var first = client();
        var head = create(first);
        String path = ROOT + "/" + head.get("id");
        var initial = submission(head, "initial");
        initial.put("references", List.of(Map.of("sourceId", "src", "table", "orders")));
        assertThat(send(first, path, initial)).contains("needs-input", "diagnostics").doesNotContain("data-proposal");
        var correction = submission(request(first, get(path), 200), "correction");
        correction.put("text", "Include customer information");
        correction.put("references", List.of(Map.of("sourceId", "src", "table", "customers")));
        assertThat(send(first, path, correction)).contains("text-delta", "completed").doesNotContain("data-proposal");
        assertThat(contexts.getLast().get("sources").toString()).contains("orders", "customers");
        var reopened = client();
        var followup = submission(request(reopened, get(path), 200), "continue");
        followup.put("text", "Keep the original destination");
        assertThat(send(reopened, path, followup)).contains("text-delta", "completed").doesNotContain("data-proposal");
        assertThat(contexts).hasSize(3);
        assertThat(contexts.getLast().get("sources").toString()).contains("orders", "customers").doesNotContain("alternate");
        assertThat(AssistantWizardJson.object(contexts.getLast().get("necessaryClarification"))).containsKey("diagnostics");
        var added = submission(request(reopened, get(path), 200), "add-payment");
        added.put("text", "Include payment information");
        added.put("references", List.of(Map.of("sourceId", "src", "table", "payments")));
        assertThat(send(reopened, path, added)).contains("text-delta", "completed");
        assertThat(contexts.getLast().get("sources").toString()).contains("orders", "customers", "payments");
        verify(fixture.db, never()).replaceDraft(any());
    }

    @Test void reducedCatalogControlsHistoryAndContinuationAfterAnOmittedTableIsRemoved() throws Exception {
        try (var provider = new ConversationProviderFixture()) {
            var settings = new AiProviderSettings("openai-compatible", "https://api.example.test/v1", "test", "test");
            doReturn(new AiProviderController.Route(settings, provider.client)).when(providers).assistantRoute("local", model);
            var orders = new SchemaReport.Table("orders", List.of(new SchemaReport.Field("id", "int")), List.of("id"), List.of());
            var audit = new SchemaReport.Table("optional_audit", List.of(new SchemaReport.Field("event", "int")), List.of(), List.of());
            when(schemas.findForCurrentConfiguration(eq("src"), any())).thenReturn(Optional.of(
                    new SchemaReport("src", "mysql", List.of(orders, audit), 1)));
            var browser = client();
            var head = create(browser);
            String path = ROOT + "/" + head.get("id");
            assertThat(send(browser, path, submission(head, "broad"))).contains("OrderAnswer1.");
            assertThat(provider.requests.getFirst()).contains("optional_audit");

            var wide = new SchemaReport.Table("optional_audit", List.of(
                    new SchemaReport.Field("event", "\u4e2d".repeat(30000))), List.of(), List.of());
            when(schemas.findForCurrentConfiguration(eq("src"), any())).thenReturn(Optional.of(
                    new SchemaReport("src", "mysql", List.of(orders, wide), 2)));
            assertThat(send(browser, path, submission(request(browser, get(path), 200), "narrow")))
                    .contains("OrderAnswer2.", "completed");
            assertThat(provider.requests).hasSize(2);
            assertThat(provider.requests.getLast()).contains("orders").doesNotContain("optional_audit");

            when(schemas.findForCurrentConfiguration(eq("src"), any())).thenReturn(Optional.of(
                    new SchemaReport("src", "mysql", List.of(orders), 3)));
            restrictOrdersSource(List.of(io.tapstate.core.model.TableRef.literal("orders")));
            var resumed = request(client(), get(path), 200);
            assertThat(request(browser, get(path + "/messages"), 200).toString())
                    .contains("OrderAnswer2.").doesNotContain("OrderAnswer1.");
            assertThat(send(browser, path, submission(resumed, "continue"))).contains("OrderAnswer3.");
            assertThat(provider.requests.get(1)).doesNotContain("OrderAnswer1.");
            assertThat(provider.requests.getLast()).contains("OrderAnswer2.").doesNotContain("OrderAnswer1.");

            var ready = request(browser, get(path), 200);
            restrictOrdersSource(List.of());
            assertThat(request(browser, body(post(path + "/turns"), submission(ready, "blocked")), 404))
                    .containsEntry("code", ControlError.AI_CONVERSATION_NOT_FOUND.code());
            assertThat(provider.requests).hasSize(3);
            verify(fixture.db, never()).replaceDraft(any());
        }
    }

    private void restrictOrdersSource(List<io.tapstate.core.model.TableRef> tables) {
        var source = new io.tapstate.core.model.SourceResource("src", null, "mysql", Map.of(), null, tables, null, null);
        var target = new io.tapstate.core.model.SourceResource("dst", null, "mongodb", Map.of(), null, null, null, null);
        when(sources.conversationVisibility()).thenReturn(ConversationDependencies.visibility(Map.of("src", source, "dst", target)));
    }

    @Test void tableSelectionIgnoresRemovedOptionalSourcesButRejectsARevokedSelectedTable() throws Exception {
        blankWizard("src", "alternate", "other", "last");
        enableModel();
        var resources = new ArrayList<io.tapstate.core.model.SourceResource>();
        for (String id : List.of("src", "alternate", "other", "last", "dst")) {
            resources.add(new io.tapstate.core.model.SourceResource(id, null, "mysql", Map.of(), null,
                    List.of(io.tapstate.core.model.TableRef.literal("orders")), null, null));
        }
        var artifacts = mock(ArtifactQueryService.class);
        when(artifacts.resourceInventory("source")).thenAnswer(call -> new ArtifactQueryService.ResourceInventory(
                resources.stream().map(source -> new StoredResource(source, "scope")).toList(),
                Optional.empty(), Optional.empty(), Set.of()));
        var projection = new SourceProjectionService(mock(ApplyService.class), artifacts,
                mock(ArtifactMutationService.class), mock(SourceRepresentation.class));
        when(sources.conversationVisibility()).thenAnswer(call -> projection.conversationVisibility());
        var contexts = new ArrayList<Map<String, Object>>();
        when(model.proposeBudgeted(any(), anyList(), anyString(), anyMap(), any())).thenAnswer(call -> {
            contexts.add(call.getArgument(3));
            return Optional.of(candidate());
        });
        var first = client();
        var head = create(first);
        String path = ROOT + "/" + head.get("id");
        assertThat(send(first, path, submission(head, "ask"))).contains("select-tables")
                .doesNotContain("alternate", "other", "last", "data-proposal");
        verifyNoInteractions(model);
        var waiting = request(first, get(path), 200);
        resources.removeIf(source -> source.id().equals("last"));
        blankWizard("src", "alternate", "other");
        var selection = submission(waiting, "choose");
        selection.put("text", "Use the selected order table");
        selection.put("references", List.of(Map.of("sourceId", "src", "table", "orders")));
        assertThat(send(client(), path, selection)).contains("data-proposal", "completed");
        assertThat(contexts).hasSize(1);
        assertThat(contexts.getFirst().get("sources").toString()).contains("src", "orders")
                .doesNotContain("alternate", "other", "last");
        var ready = request(first, get(path), 200);
        resources.replaceAll(source -> source.id().equals("src")
                ? new io.tapstate.core.model.SourceResource("src", null, "mysql", Map.of(), null, List.of(), null, null)
                : source);
        assertThat(request(first, body(post(path + "/turns"), submission(ready, "revoked")), 404))
                .containsEntry("code", ControlError.AI_CONVERSATION_NOT_FOUND.code());
        assertThat(contexts).hasSize(1);
        verify(fixture.db, never()).replaceDraft(any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void discardingAProposalKeepsTheAuthorSelectedTableButDropsTheWorkingWizard(boolean additionalTable) throws Exception {
        blankWizard("src", "alternate", "other", "last");
        var tables = List.of("orders", "customers").stream()
                .map(table -> new SchemaReport.Table(table, List.of(new SchemaReport.Field("id", "int")), List.of("id"), List.of())).toList();
        when(schemas.findForCurrentConfiguration(eq("src"), any())).thenReturn(Optional.of(new SchemaReport("src", "mysql", tables, 1)));
        enableModel();
        var contexts = new ArrayList<Map<String, Object>>();
        var histories = new ArrayList<List<?>>();
        when(model.proposeBudgeted(any(), anyList(), anyString(), anyMap(), any())).thenAnswer(call -> {
            contexts.add(call.getArgument(3));
            histories.add(call.getArgument(1));
            call.getArgument(4, AiProviderClient.Output.class).accept("Rejected-design-explanation.");
            return Optional.of(candidate());
        });
        var first = client();
        var head = create(first);
        String path = ROOT + "/" + head.get("id");
        var selected = submission(head, "explicit");
        selected.put("references", List.of(Map.of("sourceId", "src", "table", "orders")));
        assertThat(send(first, path, selected)).contains("data-proposal");
        var pending = request(first, get(path), 200);
        var proposal = AssistantWizardJson.object(pending.get("proposal"));
        request(first, body(post(path + "/proposals/" + proposal.get("id") + ":reject"),
                Map.of("expectedVersion", pending.get("version"), "actionKey", "dismiss")), 204);

        var reopened = client();
        var followup = submission(request(reopened, get(path), 200), "next");
        followup.put("text", "Design a different model using only the order id");
        if (additionalTable) {
            followup.put("text", "Add customer information to a different model");
            followup.put("references", List.of(Map.of("sourceId", "src", "table", "customers")));
        }
        assertThat(send(reopened, path, followup)).contains("data-proposal", "completed").doesNotContain("select-tables");
        assertThat(contexts).hasSize(2);
        assertThat(histories.getLast()).isEmpty();
        assertThat(contexts.getLast()).doesNotContainKey("workingWizard");
        assertThat(contexts.getLast().get("sources").toString()).contains("src", "orders")
                .doesNotContain("alternate", "other", "last");
        if (additionalTable) assertThat(contexts.getLast().get("sources").toString()).contains("customers");
        verify(fixture.db, never()).replaceDraft(any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"withdraw", "replace"})
    void aChangedRequirementCannotRestoreItsEarlierClarification(String action) throws Exception {
        blankWizard("src", "alternate", "other", "last");
        enableModel();
        var contexts = new ArrayList<Map<String, Object>>();
        when(model.proposeBudgeted(any(), anyList(), anyString(), anyMap(), any())).thenAnswer(call -> {
            contexts.add(call.getArgument(3));
            call.getArgument(4, AiProviderClient.Output.class).accept("I will use those tables.");
            return Optional.empty();
        });
        var first = client();
        var head = create(first);
        String path = ROOT + "/" + head.get("id");
        var initial = submission(head, "obsolete");
        initial.put("text", "Obsolete request for private totals");
        var original = request(first, body(post(path + "/turns"), initial), 202);
        assertThat(stream(first, path + "/turns/" + original.get("turnId"), null)).contains("select-tables");
        var confirm = submission(request(first, get(path), 200), "confirm-obsolete");
        confirm.remove("text");
        confirm.put("decision", Map.of("type", "confirm", "sourceTurnId", original.get("turnId"), "attemptId", "1"));
        request(first, body(post(path + "/turns"), confirm), 200);
        Object replacement = original.get("turnId");
        if ("replace".equals(action)) {
            var newer = submission(request(first, get(path), 200), "replacement");
            newer.put("text", "Use the current order id");
            newer.put("references", List.of(Map.of("sourceId", "src", "table", "orders")));
            replacement = request(first, body(post(path + "/turns"), newer), 202).get("turnId");
            assertThat(stream(first, path + "/turns/" + replacement, null)).contains("completed");
        }
        var change = submission(request(first, get(path), 200), "change-requirement");
        change.remove("text");
        change.put("decision", Map.of("type", action, "sourceTurnId", replacement, "attemptId", "1", "requirementId", original.get("turnId")));
        request(first, body(post(path + "/turns"), change), 200);
        var reopened = client();
        var followup = submission(request(reopened, get(path), 200), "fresh-request");
        followup.put("text", "Use the current order id");
        followup.put("references", List.of(Map.of("sourceId", "src", "table", "orders")));
        assertThat(send(reopened, path, followup)).contains("completed");
        assertThat(contexts.getLast().toString()).doesNotContain("Obsolete request for private totals");
        verify(fixture.db, never()).replaceDraft(any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"withdraw", "replace"})
    void aCombinedRequirementChangeCannotReplyToTheObsoleteClarification(String action) throws Exception {
        blankWizard("src", "alternate", "other", "last");
        enableModel();
        var contexts = new ArrayList<Map<String, Object>>();
        when(model.proposeBudgeted(any(), anyList(), anyString(), anyMap(), any())).thenAnswer(call -> {
            contexts.add(call.getArgument(3));
            call.getArgument(4, AiProviderClient.Output.class).accept("I will use the current request.");
            return Optional.empty();
        });
        var first = client();
        var head = create(first);
        String path = ROOT + "/" + head.get("id");
        var obsolete = submission(head, "obsolete");
        obsolete.put("text", "Obsolete request for private totals");
        var original = request(first, body(post(path + "/turns"), obsolete), 202);
        assertThat(stream(first, path + "/turns/" + original.get("turnId"), null)).contains("select-tables");
        var confirm = submission(request(first, get(path), 200), "confirm-obsolete");
        confirm.remove("text");
        confirm.put("decision", Map.of("type", "confirm", "sourceTurnId", original.get("turnId"), "attemptId", "1"));
        request(first, body(post(path + "/turns"), confirm), 200);
        Object replacement = original.get("turnId");
        if ("replace".equals(action)) {
            var newer = submission(request(first, get(path), 200), "replacement");
            newer.put("text", "Current request for order identifiers");
            replacement = request(first, body(post(path + "/turns"), newer), 202).get("turnId");
            assertThat(stream(first, path + "/turns/" + replacement, null)).contains("select-tables");
        }
        var change = submission(request(first, get(path), 200), "combined-change");
        change.put("text", "Use only the current order identifiers");
        change.put("references", List.of(Map.of("sourceId", "src", "table", "orders")));
        change.put("decision", Map.of("type", action, "sourceTurnId", replacement, "attemptId", "1", "requirementId", original.get("turnId")));
        assertThat(send(first, path, change)).contains("I will use the current ", "completed");
        assertThat(contexts.getLast().toString()).doesNotContain("Obsolete request for private totals");
        var reopened = client();
        assertThat(send(reopened, path, submission(request(reopened, get(path), 200), "continue")))
                .contains("I will use the current ", "completed");
        assertThat(contexts.getLast().toString()).doesNotContain("Obsolete request for private totals");
        verify(fixture.db, never()).replaceDraft(any());
    }

    @Test void confirmingAReferenceFreeRequirementKeepsExplicitSelectionsWhenTheProposalBecomesStale() throws Exception {
        blankWizard("src", "alternate", "other", "last");
        enableModel();
        var contexts = new ArrayList<Map<String, Object>>();
        when(model.proposeBudgeted(any(), anyList(), anyString(), anyMap(), any())).thenAnswer(call -> {
            contexts.add(call.getArgument(3));
            return Optional.of(candidate());
        });
        var first = client();
        var head = create(first);
        String path = ROOT + "/" + head.get("id");
        var original = request(first, body(post(path + "/turns"), submission(head, "ask")), 202);
        assertThat(stream(first, path + "/turns/" + original.get("turnId"), null)).contains("select-tables");
        var selection = submission(request(first, get(path), 200), "choose");
        selection.put("text", "Use the selected order table");
        selection.put("references", List.of(Map.of("sourceId", "src", "table", "orders")));
        assertThat(send(first, path, selection)).contains("data-proposal");
        var confirm = submission(request(first, get(path), 200), "confirm");
        confirm.remove("text");
        confirm.put("decision", Map.of("type", "confirm", "sourceTurnId", original.get("turnId"), "attemptId", "1"));
        request(first, body(post(path + "/turns"), confirm), 200);
        var reopened = client();
        var stale = request(reopened, get(path), 200);
        assertThat(AssistantWizardJson.object(stale.get("proposal"))).containsEntry("status", "stale");
        assertThat(send(reopened, path, submission(stale, "regenerate")))
                .contains("data-proposal", "completed").doesNotContain("select-tables");
        assertThat(contexts).hasSize(2);
        assertThat(contexts.getLast()).doesNotContainKey("workingWizard");
        assertThat(contexts.getLast().get("sources").toString()).contains("src", "orders")
                .doesNotContain("alternate", "other", "last");
        assertThat(contexts.getLast().get("effectiveRequirements").toString()).contains("Design one record per order");
        verify(fixture.db, never()).replaceDraft(any());
    }

    @Test void aNewClientRestoresManualTitlesAndStaleRenameCannotOverwriteThem() throws Exception {
        var first = client();
        var head = create(first);
        String path = ROOT + "/" + head.get("id");
        var renamed = request(first, body(patch(path).header("If-Match", "\"1\""), Map.of("title", "Order documents")), 200);
        assertThat(renamed).containsEntry("titleSource", "manual");
        var second = client();
        assertThat(request(second, get(path), 200)).containsEntry("title", "Order documents");
        assertThat(request(second, body(patch(path).header("If-Match", "\"1\""), Map.of("title", "Stale edit")), 412))
                .containsEntry("code", ControlError.AI_CONVERSATION_CHANGED.code());
        assertThat(request(second, get(path), 200)).containsEntry("title", "Order documents");
        request(second, delete(path).header("If-Match", "\"2\""), 204);
        request(first, get(path), 404);
    }

    @Test void acceptedTurnSurvivesRouteRefusalAndReplayDoesNotDispatchAgain() throws Exception {
        var first = client();
        var head = create(first);
        String path = ROOT + "/" + head.get("id");
        var body = submission(head, "question-1");
        var accepted = request(first, body(post(path + "/turns"), body), 202);
        var replay = request(client(), body(post(path + "/turns"), body), 202);
        assertThat(replay).isEqualTo(accepted);
        verify(providers).assistantRoute("local", model);
        String turn = path + "/turns/" + accepted.get("turnId");
        var restored = request(client(), get(turn + "/attempts/1"), 200);
        assertThat(restored).containsEntry("state", "failed");
        assertThat(json.writeValueAsString(restored)).contains(ControlError.AI_NOT_CONFIGURED.code());
        var fresh = request(first, get(path), 200);
        assertThat(json.writeValueAsString(fresh.get("generation"))).contains("failed");
        verify(fixture.db).append(anyString(), any(Turn.class));
        verify(fixture.db).append(anyString(), any(Part.class));
        request(first, body(post(path + "/turns"), submission(head, "question-2")), 412);
        verify(fixture.db).append(anyString(), any(Turn.class));
        var action = Map.of("actionKey", "retry-1", "expectedAttempt", "1", "expectedVersion", fresh.get("version"));
        var retried = request(first, body(post(turn + ":retry"), action), 202);
        assertThat(retried).containsEntry("attemptId", "2");
        assertThat(request(client(), body(post(turn + ":retry"), action), 202)).isEqualTo(retried);
        verify(providers, times(2)).assistantRoute("local", model);
        var receipt = request(client(), get(path + "/actions/retry-1"), 200);
        assertThat(receipt).doesNotContainKey("digest");
        assertThat(json.writeValueAsString(receipt)).contains("attemptId", "2");
        assertThat(request(first, get(turn + "/attempts/2"), 200)).containsEntry("state", "failed");
        var terminal = request(first, get(path), 200);
        request(first, body(post(turn + ":stop"), Map.of("actionKey", "stop-1", "expectedAttempt", "2", "expectedVersion", terminal.get("version"))), 200);
        verify(fixture.db).recordReceipt(anyString(), eq("retry-1"), anyString());
        verify(fixture.db).append(anyString(), any(Turn.class));
    }

    @Test void editingAnAcceptedQuestionCreatesABranchAndRejectsTheOldComposer() throws Exception {
        var first = client();
        var initial = create(first);
        String path = ROOT + "/" + initial.get("id");
        var original = submission(initial, "original");
        original.put("references", List.of(Map.of("sourceId", "src", "table", "orders")));
        var accepted = request(first, body(post(path + "/turns"), original), 202);
        verify(schemas).findForCurrentConfiguration("src", null);
        var head = request(first, get(path), 200);
        var edit = submission(head, "edit");
        edit.put("editedTurnId", accepted.get("turnId"));
        edit.put("text", "One order with customer details");
        request(first, body(post(path + "/turns"), edit), 202);
        var edited = request(client(), get(path), 200);
        assertThat(edited.get("branchId")).isNotEqualTo(initial.get("branchId"));
        var stale = submission(edited, "stale-branch");
        stale.put("branchId", initial.get("branchId"));
        request(first, body(post(path + "/turns"), stale), 412);
        verify(fixture.db, times(2)).append(anyString(), any(Turn.class));
        verify(providers, times(2)).assistantRoute("local", model);
        request(first, get(path + "/actions/unknown"), 404);
    }

    @Test void stoppingAndDeletingSilentRepliesFreesCapacityForAnotherConversation() throws Exception {
        enableModel();
        var entered = new java.util.concurrent.CountDownLatch(4);
        var release = new java.util.concurrent.CountDownLatch(1);
        var providers = new java.util.concurrent.CopyOnWriteArrayList<Thread>();
        when(model.proposeBudgeted(any(), anyList(), anyString(), anyMap(), any())).thenAnswer(call -> {
            if ("Design one record per order".equals(call.getArgument(2))) return Optional.of(candidate());
            providers.add(Thread.currentThread());
            entered.countDown();
            try {
                release.await();
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                throw AiProviderService.error(ControlError.AI_PROVIDER_FAILED);
            }
            return Optional.empty();
        });
        var author = client();
        var other = client();
        var paths = new ArrayList<String>();
        var attempts = new ArrayList<Map<String, Object>>();
        try {
            for (int i = 0; i < 4; i++) {
                var head = create(author);
                String path = ROOT + "/" + head.get("id");
                var request = submission(head, "waiting-" + i);
                request.put("text", "Describe the schema");
                paths.add(path);
                attempts.add(request(author, body(post(path + "/turns"), request), 202));
            }
            assertThat(entered.await(8, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            for (int i = 0; i < paths.size(); i++) {
                var path = paths.get(i);
                var version = request(other, get(path), 200).get("version");
                if (i % 2 == 0) {
                    var action = Map.of("actionKey", "stop-" + i, "expectedVersion", version, "expectedAttempt", "1");
                    String turn = path + "/turns/" + attempts.get(i).get("turnId");
                    var stopped = request(other, body(post(turn + ":stop"), action), 200);
                    assertThat(stopped).containsEntry("state", "cancelled");
                    var receipt = request(other, get(path + "/actions/stop-" + i), 200);
                    assertThat(receipt).containsOnlyKeys("result");
                    assertThat(receipt.get("result")).isEqualTo(stopped);
                    assertThat(request(other, body(post(turn + ":stop"), action), 200)).isEqualTo(stopped);
                } else {
                    request(other, delete(path).header("If-Match", "\"" + version + "\""), 204);
                }
            }
            for (Thread producer : providers) {
                assertThat(producer.join(java.time.Duration.ofSeconds(5))).as("cancelled provider exited").isTrue();
            }
            var fresh = create(other);
            assertThat(send(other, ROOT + "/" + fresh.get("id"), submission(fresh, "after-stops")))
                    .contains("data-proposal").doesNotContain(ControlError.AI_OVERLOADED.code());
            verify(fixture.db, never()).replaceDraft(any());
        } finally {
            release.countDown();
            for (Thread producer : providers) producer.join(java.time.Duration.ofSeconds(5));
        }
    }

    @Test void unsafeOrUnrecognizedSubmissionsLeaveTheConversationUntouched() throws Exception {
        var first = client();
        var initial = create(first);
        String path = ROOT + "/" + initial.get("id");
        for (var text : List.of("password=private-value", "redis://:private-value@host/0", "Use {broken-json", "")) {
            var input = submission(initial, "refused");
            input.put("text", text);
            assertThat(request(first, body(post(path + "/turns"), input), 400)).containsEntry("code", ControlError.MALFORMED_REQUEST.code());
        }
        assertThat(request(client(), get(path), 200)).containsEntry("version", initial.get("version"));
        verify(fixture.db, never()).append(anyString(), any(Turn.class));
        verify(providers, never()).assistantRoute("local", model);
        request(first, body(patch(path).header("If-Match", "invalid"), Map.of("title", "Safe title")), 400);
        assertThat(request(first, body(patch(path), Map.of("title", "Safe title")), 400))
                .containsEntry("code", ControlError.MALFORMED_REQUEST.code());
        assertThat(request(first, delete(path), 400))
                .containsEntry("code", ControlError.MALFORMED_REQUEST.code());
        assertThat(request(client(), get(path), 200)).containsEntry("version", initial.get("version"));
    }

}
