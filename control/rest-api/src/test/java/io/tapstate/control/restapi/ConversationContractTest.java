package io.tapstate.control.restapi;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.AiConversationStore.*;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static io.tapstate.control.core.ConversationState.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConversationContractTest {
    private final JsonMapper json = JsonMapper.builder().build();
    private final ConversationAccess access = new ConversationAccess(null, new Scope("local", "author", "orders-sync"),
            "author", null, null, json, Locale.ENGLISH, () -> {});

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
        var sources = List.of(input, Map.of("sourceId","other","tables",List.of(customers)));
        assertThat(AssistantModelEvidence.supports(draft.wizard(), Map.of("sources",sources))).isFalse();
        var selected = Map.of("sourceId","orders_mysql","table","customers");
        assertThat(AssistantModelEvidence.supports(draft.wizard(), Map.of("sources",sources,"references",List.of(selected))))
                .isTrue();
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
        var proposal = new Proposal("p", "t1", "1", 4, 1, basis, Set.of());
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
        var db = org.mockito.Mockito.mock(Read.class);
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
                    "answer", null, 30);
            runs.put(ref, new Attempt(id, "1", 0, access.encode(run)));
            frames.put(ref, List.of(new Part(id, "1", 1, access.encode(Map.of("type","text-delta","delta","reply " + n))),
                    new Part(id, "1", 2, access.encode(Map.of("type","finish")))));
        }
        org.mockito.Mockito.when(db.turns("c", 69, 64)).thenReturn(turns.subList(0,64));
        org.mockito.Mockito.when(db.turns("c", 5, 64)).thenReturn(turns.subList(64,68));
        org.mockito.Mockito.when(db.attempts(org.mockito.ArgumentMatchers.anyList())).thenReturn(runs);
        org.mockito.Mockito.when(db.initialParts(org.mockito.ArgumentMatchers.anyList(),
                org.mockito.ArgumentMatchers.anyInt())).thenReturn(frames);
        var current = new Question("next", "digest", "t68", "1", Path.empty(), 69, null, List.of(), null, null);
        var groups = worker.history(db, current, 69);
        assertThat(groups).hasSize(66);
        assertThat(groups.getFirst().getFirst()).containsEntry("content", "Question 1");
        assertThat(groups.get(1).getFirst()).containsEntry("content", "Question 4");
        assertThat(groups.getLast().getLast()).containsEntry("content", "reply 68");
    }

    @Test void submissionRejectsExcessOrUnboundedReferencesAndOldClientsNeedNone() {
        String raw = "{\"text\":\"Model\",\"clientTurnId\":\"key\",\"revision\":1,\"expectedVersion\":1}";
        assertThat(json.readValue(raw, ConversationTurns.Submit.class).references()).isEmpty();
        var refs = List.of(new Reference("db", "orders"));
        assertThatThrownBy(() -> new ConversationTurns.Submit("key",1,"main","pipeline-assist",1,"tag",
                "a".repeat(23999),null,null,null,null,null,refs)).isInstanceOf(TapstateException.class);
    }
}
