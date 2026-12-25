package io.tapstate.control.restapi;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.AiConversationStore;
import io.tapstate.spi.store.AiConversationStore.*;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftSummary;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static io.tapstate.control.core.ConversationState.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

class ConversationContractTest {
    private final JsonMapper json = JsonMapper.builder().build();
    private final ConversationAccess access = new ConversationAccess(null, new Scope("local", "author", "orders-sync"),
            "author", null, null, json, Locale.ENGLISH, () -> {});

    @Test void concurrentDraftRevisionConflictsReplayOnlyMatchingScopedReceipts() {
        var db = mock(Read.class);
        var store = mock(AiConversationStore.class);
        var drafts = mock(io.tapstate.control.core.PipelineDraftService.class);
        var scoped = new ConversationAccess(store, access.scope(), "author", drafts, null, json, Locale.ENGLISH, () -> {});
        when(store.read(eq(access.scope()), any())).thenAnswer(call -> {
            java.util.function.Function<Read,?> read = call.getArgument(1);
            return read.apply(db);
        });
        var now = java.time.Instant.EPOCH;
        when(db.draft()).thenReturn(new PipelineDraftSummary("orders-sync", PipelineDraft.Mode.WIZARD, "Orders",
                "", 1L, null, null, null, now, now, "author"));
        when(db.header("c")).thenReturn(Optional.of(new Header("c", "create", 2, 100L, scoped.encode(Head.empty(null, "a")))));
        var proof = new ConversationReview.Proof("c", "p", "a", 2, new Basis("tag", "req"),
                scoped.digest(Map.of()), Long.MAX_VALUE);
        when(db.unseal("apply", "token")).thenReturn(scoped.encode(proof));
        var conflict = new TapstateException(io.tapstate.control.core.PipelineDraftError.REVISION_CONFLICT,
                Map.of("id", "orders-sync"), null);
        when(drafts.find("orders-sync")).thenThrow(conflict);
        var digest = scoped.digest(List.of("apply", "tag", "token", Map.of()));
        var receipt = scoped.encode(new ConversationReview.Receipt(digest, "applied", 2, "next"));
        when(db.receipt("c", "key")).thenReturn(Optional.empty()).thenReturn(Optional.of(receipt));
        var review = new ConversationReview(scoped);
        var result = review.apply("tag", "token", "key", Map.of(), null);
        assertThat(result.receipt()).containsEntry("status", "applied").doesNotContainKey("digest");
        assertThatThrownBy(() -> review.apply("tag", "token", "other", Map.of(), null)).isSameAs(conflict);
        when(db.receipt("c", "key")).thenReturn(Optional.empty()).thenReturn(Optional.of(receipt));
        assertThatThrownBy(() -> review.apply("tag", "token", "key", Map.of("name", "other"), null))
                .isInstanceOfSatisfying(TapstateException.class, ex -> assertThat(ex.code()).isEqualTo(conflict().code()));
        verify(store, never()).write(any(), any(), any());
    }

    @Test void reviewedWebMutationIncludesSettingsDestinationAndEveryRelationship() throws Exception {
        var fixture = access.fields(new String(getClass().getResourceAsStream("/builder-reviewed-draft.json").readAllBytes(),
                java.nio.charset.StandardCharsets.UTF_8));
        var view = AssistantWizardJson.object(fixture.get("candidateWizard"));
        var body = AssistantWizardJson.object(fixture.get("draft"));
        var original = new LinkedHashMap<>(body);
        var wizard = new LinkedHashMap<>(AssistantWizardJson.object(body.get("wizard")));
        wizard.put("related", List.of());
        original.put("wizard", wizard);
        var base = PipelineDraftJson.read(json, original, "orders-sync", 1, "author");
        var review = new ConversationReview(access);
        review.checkMutation(base, view, body);
        for (var changed : List.of("name", "description", "baseArtifactHash", "settings", "wizard")) {
            var tampered = new LinkedHashMap<>(body);
            tampered.put(changed, switch (changed) {
                case "settings" -> Map.of("readMode", "snapshot_only");
                case "wizard" -> wizard;
                default -> "substitution";
            });
            assertThatThrownBy(() -> review.checkMutation(base, view, tampered)).isInstanceOf(TapstateException.class);
        }
    }

    @Test void modelEvidenceRefusesAmbiguousNamesUnprovenObjectKeysAndIncompatibleJoins() throws Exception {
        var fixture = access.fields(new String(getClass().getResourceAsStream("/builder-reviewed-draft.json").readAllBytes(),
                java.nio.charset.StandardCharsets.UTF_8));
        var draft = PipelineDraftJson.read(json, AssistantWizardJson.object(fixture.get("draft")), "orders-sync", 1, "author");
        var orders = table("orders", List.of("id"), "int", "customer_id");
        var items = table("order_items", List.of("id"), "int", "order_id");
        var customers = table("customers", List.of("id"), "int", "name");
        var input = Map.of("sourceId","orders_mysql","tables",List.of(orders,items,customers));
        assertThat(AssistantModelEvidence.supports(draft.wizard(), Map.of("sources",List.of(input)))).isTrue();
        for (var unproven : List.of(table("customers",List.of("name"),"int","name"),
                table("customers",List.of("id"),"varchar","name"),table("customers",List.of(),"int","name"))) {
            assertThat(AssistantModelEvidence.supports(draft.wizard(), Map.of("sources", List.of(
                    Map.of("sourceId","orders_mysql","tables",List.of(orders,items,unproven)))))).isFalse();
        }
        var two = List.of(input, Map.of("sourceId","other","tables",List.of(orders, customers)));
        var first = AssistantModelEvidence.ambiguity(draft.wizard(), Map.of("sources", two));
        assertThat((List<?>)first.get("unresolvedTables")).hasSize(2);
        var order = Map.of("sourceId", "orders_mysql", "table", "orders");
        var next = AssistantModelEvidence.ambiguity(draft.wizard(), Map.of("sources", two, "references", List.of(order)));
        assertThat(next.get("choices")).isEqualTo(List.of(
                Map.of("sourceId","orders_mysql","table","customers"), Map.of("sourceId","other","table","customers")));
        assertThat((List<?>)next.get("companionTables")).hasSize(2);
        var sources = List.of(input, Map.of("sourceId","other","tables",List.of(customers)));
        assertThat(AssistantModelEvidence.supports(draft.wizard(), Map.of("sources",sources))).isFalse();
        var selected = Map.of("sourceId","orders_mysql","table","customers");
        assertThat(AssistantModelEvidence.supports(draft.wizard(), Map.of("sources",sources,"references",List.of(selected))))
                .isTrue();
    }

    @Test void fieldDifferencesRequireAuthorizedColumnsAndAnExactProjection() throws Exception {
        var fixture = AssistantWizardJson.object(json.readValue(getClass().getResourceAsStream("/builder-reviewed-draft.json")
                .readAllBytes(), Map.class));
        var wizard = PipelineDraftJson.read(json, AssistantWizardJson.object(fixture.get("draft")),
                "orders-sync", 1, "author").wizard();
        Map<String,Object> context = Map.of("sources", List.of(Map.of("sourceId", "orders_mysql",
                "tables", List.of(table("customers", List.of("id"), "int", "name")))));
        java.util.function.Function<String, PipelineDraft.Wizard> mapped = expr -> new PipelineDraft.Wizard(
                wizard.root(), wizard.related(), List.of(new PipelineDraft.Transform("project", "map",
                Map.of("customer", expr))), wizard.output());
        var valid = mapped.apply("={'name': after.customer.name}");
        assertThat(AssistantModelEvidence.outputFields(wizard, valid, context))
                .containsExactly(Map.of("path", "customer", "before", List.of("id", "name"), "after", List.of("name")));
        assertThat(AssistantModelEvidence.outputFields(wizard, valid, Map.of())).isEmpty();
        for (String uncertain : List.of("={'name': after.customer.id}", "={'phone': after.customer.phone}",
                "={'name': before.customer.name}", "={'name': after.other.name}", "=after.customer", "={'name': 1}")) {
            assertThat(AssistantModelEvidence.outputFields(wizard, mapped.apply(uncertain), context)).isEmpty();
        }
    }

    private static Map<String,Object> table(String name, List<String> primary, String type, String other) {
        return Map.of("name",name,"primaryKey",primary,"fields",List.of(
                Map.of("name","id","type",type),Map.of("name",other,"type",type)));
    }

    @Test void manualTitleSurvivesAutomaticIntentAndInterruptedWorkerCannotBeResumed() {
        Head empty = Head.empty(null, "digest");
        Head running = empty.progress(1, Path.empty().advance("turn", "main", null),
                new Generation("turn", "1", "running"), Set.of("orders"), 80);
        Head manual = running.rename(" Custom name ").nameIntent("Automatic");
        assertThat(manual.title()).isEqualTo("Custom name");
        assertThat(manual.titleSource()).isEqualTo("manual");
        assertThat(running.nameIntent("Design").titleDependencies()).containsExactly("orders");
        for (String bad : List.of("", "x".repeat(65), "secret=private", "invalid\nname"))
            assertThatThrownBy(() -> running.rename(bad)).isInstanceOf(TapstateException.class);
        var h = new Header("chat", "create", 4, 1L, access.encode(manual));
        var run = new Run(new Basis("one","none"), "running", 5, Set.of("orders"), "answer", null, 42);
        var lost = new Expired(h, new Attempt("turn", "1", 90, access.encode(run)));
        assertThatThrownBy(() -> ConversationMaintenance.interrupt(json, lost, 89)).isInstanceOf(TapstateException.class);
        var end = ConversationMaintenance.interrupt(json, lost, 90);
        assertThat(end.terminal().seq()).isEqualTo(6);
        assertThat(access.fields(end.terminal().data())).containsOnlyKeys("type", "state");
        assertThat(access.head(end.header()).title()).isEqualTo("Custom name");
        assertThat(access.run(end.attempt()).state()).isEqualTo("interrupted");
        assertThatThrownBy(() -> ConversationMaintenance.interrupt(json, new Expired(end.header(), lost.attempt()), 91))
                .isInstanceOf(TapstateException.class);
    }

    @Test void changesToRequirementsInvalidateTheSameRevisionAndCannotBleedIntoAnEditedParent() {
        var original = Path.empty().advance("t1", "main", null);
        var basis = new Basis("one", access.digest(original.requirements()));
        var proposal = new Proposal("p", "t1", "1", 4, 1, basis, Set.of(), List.of());
        var confirmed = original.result(proposal, false).decide("confirm", new Requirement("r", "t1", "1"), 2);
        var newBasis = new Basis("one", access.digest(confirmed.requirements()));
        assertThat(proposalStatus(proposal, newBasis, null)).isEqualTo("stale");
        assertThat(proposalStatus(proposal, newBasis, "rejected")).isEqualTo("rejected");
        assertThat(original.requirements()).isEmpty();
        assertThat(confirmed.decide("replace", new Requirement("r","t3","1"), 4).requirements())
                .containsExactly(new Requirement("r","t3","1"));
        assertThat(confirmed.decide("withdraw", new Requirement("r","t1","1"), 5).requirements()).isEmpty();
    }

    @Test void credentialsSplitAtAnyFlushNeverCrossThePersistenceBoundary() {
        for (String value : List.of("password=private", "sk-0123456789abcdef", "https://user:private@host",
                "Bearer private", "-----BEGIN PRIVATE KEY-----")) {
            for (int i = 1; i < value.length(); i++) {
                var boundary = new ConversationWorker.TextBoundary();
                int split = i;
                assertThatThrownBy(() -> {
                    boundary.check(value.substring(0, split));
                    boundary.check(value.substring(split));
                }).isInstanceOf(TapstateException.class);
            }
        }
        var safe = new ConversationWorker.TextBoundary();
        safe.check("Select the customer ");
        safe.check("name and phone.");
    }

    @Test void historyWalksPastTheFirstPageWithoutIncludingFailedOrLocalTurns() {
        var db = mock(Read.class);
        var worker = new ConversationWorker(access, new ConversationTurns.Accepted("c", "next", "1", "accepted", 1));
        var turns = new java.util.ArrayList<Turn>();
        var runs = new java.util.HashMap<Ref, Attempt>();
        var frames = new java.util.HashMap<Ref, List<Part>>();
        for (int n = 68; n >= 1; n--) {
            String id = "t" + n;
            var q = new Question(n == 2 ? "" : "Question " + n, "digest", n == 1 ? null : "t" + (n - 1),
                    "1", Path.empty(), n, null, List.of(), null, null);
            turns.add(new Turn(id, n, "k" + n, access.encode(q)));
            var ref = new Ref("c", id, "1");
            var run = new Run(new Basis("1",""), n == 3 ? "failed" : "completed", 2, Set.of(),
                    n == 4 ? "proposal" : "answer", null, 30);
            runs.put(ref, new Attempt(id, "1", 0, access.encode(run)));
            frames.put(ref, List.of(new Part(id, "1", 1, access.encode(Map.of("type","text-delta","delta","reply " + n))),
                    new Part(id, "1", 2, access.encode(n == 4
                            ? Map.of("type","data-proposal","data","private payload") : Map.of("type","finish")))));
        }
        when(db.turns("c", 69, 64)).thenReturn(turns.subList(0,64));
        when(db.turns("c", 5, 64)).thenReturn(turns.subList(64,68));
        when(db.attempts(anyList())).thenReturn(runs);
        when(db.initialParts(anyList(),
                anyInt())).thenReturn(frames);
        var current = new Question("next", "digest", "t68", "1", Path.empty(), 69, null, List.of(), null, null);
        var groups = worker.history(db, current, 69);
        assertThat(groups).hasSize(66);
        assertThat(groups.getFirst().getFirst()).containsEntry("content", "Question 1");
        assertThat(groups.get(1).getFirst()).containsEntry("content", "Question 4");
        assertThat(groups.get(1).getLast()).containsExactlyInAnyOrderEntriesOf(Map.of("role","assistant","content","reply 4"));
        assertThat(groups.getLast().getLast()).containsEntry("content", "reply 68");
    }

    @Test void snapshotsFreezeHighWaterRejectGapsAndHideNewlyRestrictedDependencies() {
        var db = mock(Read.class);
        var store = mock(AiConversationStore.class);
        var assistant = mock(PipelineAssistantController.class);
        var scoped = new ConversationAccess(store, access.scope(), "author", null, assistant, json, Locale.ENGLISH, () -> {});
        when(store.read(eq(access.scope()), any())).thenAnswer(call -> {
            java.util.function.Function<Read,?> read = call.getArgument(1);
            return read.apply(db);
        });
        var now = java.time.Instant.EPOCH;
        when(db.epoch()).thenReturn("epoch-1");
        when(db.draft()).thenReturn(new PipelineDraftSummary("orders-sync", PipelineDraft.Mode.WIZARD, "Orders",
                "", 1L, null, null, null, now, now, "author"));
        var head = Head.empty(null, "first").progress(1, Path.empty(),
                new Generation("t","1","running"), Set.of("orders"), 0).nameIntent("Order details");
        when(db.header("c")).thenReturn(Optional.of(new Header("c", "key", 2, 100L, scoped.encode(head))));
        var basis = new Basis("1", "requirement");
        var active = new Run(basis, "running", 65, Set.of("orders"), "answer", null, 2048);
        var done = new Run(basis, "completed", 66, Set.of("orders"), "answer", null, 2096);
        when(db.attempt("c","t","1")).thenReturn(Optional.of(new Attempt("t","1",999,scoped.encode(active))))
                .thenReturn(Optional.of(new Attempt("t","1",0,scoped.encode(done))));
        when(assistant.visibleSources()).thenReturn(Set.of("orders"));
        var history = new ConversationHistory(scoped);
        when(db.seal(eq("cursor/snapshot/c/t/1"), anyString())).thenAnswer(c -> c.getArgument(1));
        when(db.unseal(eq("cursor/snapshot/c/t/1"), anyString())).thenAnswer(c -> c.getArgument(1));
        var delta = scoped.encode(Map.of("type","text-delta","delta","authorized"));
        when(db.parts("c","t","1",0,65,64)).thenReturn(java.util.stream.LongStream.rangeClosed(1,64)
                .mapToObj(i -> new Part("t","1",i,delta)).toList());
        when(db.parts("c","t","1",64,65,64)).thenReturn(List.of(new Part("t","1",65,delta)));
        when(db.parts("c","t","1",65,66,64)).thenReturn(List.of(new Part("t","1",66,
                scoped.encode(Map.of("type","finish","state","completed")))));
        var first = history.snapshot("c","t","1",null,null);
        assertThat(first.parts()).hasSize(64);
        var last = history.snapshot("c","t","1",first.nextCursor(),null);
        assertThat(last.parts()).hasSize(1);
        assertThat(last.state()).isEqualTo("running");
        assertThat(last.throughSeq()).isEqualTo(65);
        var resumed = history.snapshot("c","t","1",null,last.resumeAfter());
        assertThat(resumed.parts().getFirst()).containsEntry("type","finish").containsEntry("partSeq",66L);
        assertThat(resumed.state()).isEqualTo("completed");
        when(db.parts("c","t","1",63,66,64)).thenReturn(List.of(new Part("t","1",65,delta)));
        assertThatThrownBy(() -> history.snapshot("c","t","1",null,"t.1.63")).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> history.snapshot("c","t","1",null,"t.2.63")).isInstanceOf(TapstateException.class);
        assertThat(history.detail("c").toString()).contains("Order details");
        when(assistant.visibleSources()).thenReturn(Set.of());
        assertThat(history.detail("c").toString()).contains("Tapstate AI").doesNotContain("Order details", "generation");
        assertThatThrownBy(() -> history.snapshot("c","t","1",null,null)).isInstanceOf(TapstateException.class);
        verify(store, never()).write(any(), any(), any());
        verify(store, never()).create(any(), any(), any());
    }

    @Test void submissionRejectsExcessOrUnboundedReferencesAndOldClientsNeedNone() {
        String raw = "{\"text\":\"Model\",\"clientTurnId\":\"key\",\"revision\":1,\"expectedVersion\":1}";
        assertThat(json.readValue(raw, ConversationTurns.Submit.class).references()).isEmpty();
        var refs = List.of(new Reference("db", "orders"));
        assertThatThrownBy(() -> new ConversationTurns.Submit("key",1,"main","pipeline-assist",1,"tag",
                "a".repeat(23999),null,null,null,null,null,refs)).isInstanceOf(TapstateException.class);
    }
}
