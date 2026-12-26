package io.tapstate.control.core;

import io.tapstate.control.restapi.ConversationJson;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.AiConversationStore.Scope;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftSummary;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static io.tapstate.control.core.ConversationState.*;
import static io.tapstate.spi.store.AiConversationStore.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class ConversationHistoryTest {
    @Test void creationReplaysTheOriginalConversationAndRejectsConflictingOrExpiredKeys() {
        var f = new Fixture();
        String key = System.currentTimeMillis() + ":history-create-key";
        String tag = DraftVersionTag.format(f.db.draft());
        var request = new ConversationHistory.Create(key, " Orders ", tag);
        var first = view(f.history.create(request));
        String id = (String) first.get("id");
        assertThat(first).containsEntry("title", "Orders").containsEntry("version", 1L);
        assertThat(f.history.create(request)).isEqualTo(first);
        assertError(() -> f.history.create(new ConversationHistory.Create(key, " Orders ", "\"2\"")),
                ControlError.AI_CONVERSATION_CONFLICT);
        assertError(() -> f.history.create(new ConversationHistory.Create(key, "Customers", tag)),
                ControlError.AI_CONVERSATION_CONFLICT);
        verify(f.db, times(1)).create(any());
        assertError(() -> f.history.create(new ConversationHistory.Create("invalid", null, tag)), ControlError.MALFORMED_REQUEST);
        assertError(() -> f.history.create(new ConversationHistory.Create(
                (System.currentTimeMillis() - 172_800_000) + ":history-expired-key", null, tag)),
                ControlError.AI_CONVERSATION_CONFLICT);
        f.history.delete(id, 1);
        assertError(() -> f.history.create(request), ControlError.AI_CONVERSATION_CONFLICT);
        verify(f.db, times(1)).create(any());
    }

    @Test void renameAndDeleteRequireTheCurrentVersionAndDeletionReplayIsHarmless() {
        var f = new Fixture();
        var original = f.header("c", 3, 500, Head.empty(null, "digest"));
        var sibling = f.header("sibling", 1, 400, Head.empty("Other conversation", "other"));
        assertError(() -> f.history.rename("c", 2, "Orders"), ControlError.AI_CONVERSATION_CHANGED);
        assertThat(f.headers.get("c")).isEqualTo(original);
        assertThat(view(f.history.rename("c", 3, " Orders ")))
                .containsEntry("title", "Orders").containsEntry("titleSource", "manual")
                .containsEntry("version", 4L).containsEntry("activity", Instant.ofEpochMilli(500).toString());
        assertError(() -> f.history.delete("c", 3), ControlError.AI_CONVERSATION_CHANGED);
        verify(f.db, never()).delete(any());
        f.history.delete("c", 4);
        f.history.delete("c", 3);
        verify(f.db, times(1)).update(any(), eq(3L));
        verify(f.db, times(1)).delete(any());
        assertThat(f.headers.get("sibling")).isEqualTo(sibling);
        assertError(() -> f.history.detail("c"), ControlError.AI_CONVERSATION_NOT_FOUND);
        verify(f.db, never()).replaceDraft(any());
        verify(f.db, never()).reserve(anyString(), anyInt(), anyLong());
    }

    @Test void deletingAnActiveConversationCommitsCancellationBeforeItsTombstone() {
        var f = new Fixture();
        var run = new Run(new Basis("tag", "requirements"), "running", 2, Set.of("sales"), "answer", null, 80);
        when(f.db.attempt("c", "t", "1")).thenReturn(Optional.of(new Attempt("t", "1", 99, f.access.encode(run))));
        f.header("c", 3, 500, Head.empty(null, "digest").progress(1,
                Path.empty().advance("t", "main", null), new Generation("t", "1", "running"), Set.of("sales"), 80));
        f.history.delete("c", 3);
        var saved = org.mockito.ArgumentCaptor.forClass(Attempt.class);
        var deleted = org.mockito.ArgumentCaptor.forClass(Header.class);
        var order = inOrder(f.db);
        order.verify(f.db).append(eq("c"), any(Part.class));
        order.verify(f.db).save(eq("c"), saved.capture());
        order.verify(f.db).reserve(eq("c"), eq(-1), anyLong());
        order.verify(f.db).update(any(), eq(3L));
        order.verify(f.db).delete(deleted.capture());
        assertThat(f.access.run(saved.getValue())).isEqualTo(
                new Run(run.basis(), "cancelled", 3, Set.of("sales"), null, null, 80));
        assertThat(deleted.getValue().version()).isEqualTo(4);
        assertThat(f.access.head(deleted.getValue()).generation().state()).isEqualTo("cancelled");
        f.history.delete("c", 3);
        verify(f.db, times(1)).save(eq("c"), any());
        verify(f.db, never()).replaceDraft(any());
    }

    @Test void listPagesFromTheLastReturnedRowAndBatchesOnlyVisiblePageProposals() {
        var f = new Fixture();
        var path = Path.empty().advance("t", "main", null);
        var proposal = new Proposal("p", "t", "1", 1, 1, f.access.basis(f.db, path), Set.of("sales"), List.of(), "binding", Map.of());
        f.attempt("t", "1", Set.of("sales"));
        var first = f.header("first", 4, 900, Head.empty(null, "one").progress(1,
                path.result(proposal, false), new Generation("t", "1", "completed"), Set.of("sales"), 0).nameIntent("Review orders"));
        f.attempts.put(new Ref("first", "t", "1"), f.attempts.get(new Ref("c", "t", "1")));
        var second = f.header("second", 2, 800, Head.empty("Other", "two"));
        when(f.db.list(0, null, 2)).thenReturn(List.of(first, second));
        when(f.db.list(900, "first", 2)).thenReturn(List.of(second));
        var page = view(f.history.list(1, null));
        assertThat(items(page)).singleElement().satisfies(row -> {
            assertThat(row).containsEntry("id", "first").containsEntry("nextAction", "review");
            assertThat(view(row.get("proposal"))).containsEntry("status", "pending");
            assertThat(row).doesNotContainKey("requirements");
        });
        String cursor = (String) page.get("nextCursor");
        assertThat(cursor).isNotNull();
        var next = view(f.history.list(1, cursor));
        assertThat(items(next)).extracting(row -> row.get("id")).containsExactly("second");
        assertThat(next).containsEntry("nextCursor", null);
        verify(f.db).attempts(List.of(new Ref("first", "t", "1")));
        f.revoked.add("sales");
        var restricted = items(view(f.history.list(1, null))).getFirst();
        assertThat(restricted).containsEntry("title", "Tapstate AI").containsEntry("version", 4L)
                .doesNotContainKeys("titleSource", "generation", "nextAction", "proposal");
        assertThat(f.headers.get("first")).isEqualTo(first);
        // Only the authorized page may request any attempt records.
        verify(f.db).attempts(argThat(refs -> !refs.isEmpty()));
        verify(f.db, never()).attempt(anyString(), anyString(), anyString());
        verify(f.db, never()).byIds(anyString(), anyList());
        assertError(() -> f.history.list(0, null), ControlError.MALFORMED_REQUEST);
        assertError(() -> f.history.list(51, null), ControlError.MALFORMED_REQUEST);
        assertError(() -> f.history.list(1, "forged"), ControlError.MALFORMED_REQUEST);
        f.assertReadOnly();
    }

    @Test void requirementsResolveTheirSelectedAttemptsInOrderAndFailClosedAfterAccessLoss() {
        var f = new Fixture();
        var refs = List.of(new Reference("sales", "orders"));
        f.turn("t1", 1, null, "1", "Keep both line items", refs, Set.of("sales"));
        f.turn("t2", 2, "t1", "2", "Only name and phone", List.of(), Set.of());
        var path = Path.empty().decide("confirm", new Requirement("r1", "t1", "1"), 1)
                .decide("confirm", new Requirement("r2", "t2", "2"), 2);
        var header = f.header("c", 4, 500, Head.empty(null, "digest").progress(2, path,
                new Generation(null, null, "idle"), Set.of(), 0));
        var detail = view(f.history.detail("c"));
        assertThat(detail.get("requirements")).isEqualTo(List.of(
                Map.of("id", "r1", "sourceTurnId", "t1", "text", "Keep both line items"),
                Map.of("id", "r2", "sourceTurnId", "t2", "text", "Only name and phone")));
        var dependencies = new HashSet<String>();
        var resolved = f.history.requirements(f.db, "c", path, f.access.visibility(), dependencies::addAll);
        assertThat(dependencies).containsExactly("sales");
        assertThat(resolved.getFirst().modelContext()).containsEntry("references",
                List.of(Map.of("sourceId", "sales", "table", "orders")));
        assertThat(resolved.getLast().modelContext()).isEqualTo(resolved.getLast().summary());
        f.revoked.add("sales");
        assertError(() -> f.history.detail("c"), ControlError.AI_CONVERSATION_CHANGED);
        f.revoked.clear();
        f.turns.remove("t1");
        assertError(() -> f.history.detail("c"), ControlError.AI_CONVERSATION_NOT_FOUND);
        assertThat(f.headers.get("c")).isEqualTo(header);
        verify(f.db, never()).turn(anyString(), anyString());
        f.assertReadOnly();
    }

    @Test void messagePagesFollowParentsAcrossUnrelatedRowsAndKeepRevokedTurnsAsPlaceholders() {
        var f = new Fixture();
        f.turn("t1", 1, null, "1", "Original question", List.of(), Set.of());
        f.turn("t2", 2, "t1", "1", "Restricted customer details",
                List.of(new Reference("private", "customers")), Set.of("private"));
        f.turn("orphan", 3, "t1", "1", "Other branch", List.of(), Set.of());
        f.turn("t4", 4, "t2", "2", "Latest question", List.of(), Set.of());
        var path = Path.empty().advance("t4", "main", null);
        f.header("c", 7, 500, Head.empty(null, "digest").progress(4, path,
                new Generation("t4", "2", "completed"), Set.of(), 0));
        f.revoked.add("private");
        var newest = view(f.history.messages("c", null, null, 1));
        assertThat(items(newest)).singleElement().satisfies(row -> assertThat(row)
                .containsEntry("turnId", "t4").containsEntry("previousAttemptId", "1")
                .containsEntry("text", "Latest question"));
        String cursor = (String) newest.get("nextCursor");
        var middle = view(f.history.messages("c", null, cursor, 1));
        assertThat(items(middle)).containsExactly(Map.of("turnId", "t2", "parentTurnId", "t1",
                "attemptId", "1", "state", "unavailable", "text", "", "parts", List.of()));
        var oldest = view(f.history.messages("c", null, (String) middle.get("nextCursor"), 1));
        assertThat(items(oldest)).extracting(row -> row.get("text")).containsExactly("Original question");
        assertThat(oldest).containsEntry("nextCursor", null);
        assertError(() -> f.history.messages("c", "previous.orphan", cursor, 1), ControlError.AI_CONVERSATION_CHANGED);
        var previous = view(f.history.messages("c", "previous.orphan", null, 10));
        assertThat(items(previous)).extracting(row -> row.get("turnId")).containsExactly("t1", "orphan");
        assertThat(previous).containsEntry("nextCursor", null);
        assertError(() -> f.history.messages("c", "unknown", null, 1), ControlError.AI_CONVERSATION_CHANGED);
        verify(f.db, never()).initialParts(argThat(batch -> batch.contains(new Ref("c", "t2", "1"))), anyInt());
        f.assertReadOnly();
    }

    private static void assertError(Runnable action, ControlError code) {
        assertThatThrownBy(action::run).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(code));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> view(Object value) { return (Map<String, Object>) value; }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> items(Map<String, Object> page) {
        return (List<Map<String, Object>>) page.get("items");
    }

    private static final class Fixture extends ConversationStoreFixture {
        final ConversationAssistant assistant = mock(ConversationAssistant.class);
        final Set<String> revoked = new HashSet<>();
        final Scope scope = new Scope("local", "author", "orders-sync");
        final ConversationAccess access = new ConversationAccess(store, scope, "author", null, assistant,
                new ConversationJson(JsonMapper.builder().build()), Locale.ENGLISH, () -> {});
        final ConversationHistory history = new ConversationHistory(access);

        Fixture() {
            super(new PipelineDraftSummary("orders-sync", PipelineDraft.Mode.WIZARD,
                    "Orders", "", 1L, null, null, null, Instant.EPOCH, Instant.EPOCH, "author"));
            when(assistant.sourceSnapshot()).thenAnswer(call ->
                    visibility(dependencies -> java.util.Collections.disjoint(dependencies, revoked)));
        }

        Header header(String id, long version, long activity, Head head) {
            var header = new Header(id, "create-" + id, version, activity, access.encode(head));
            headers.put(id, header);
            return header;
        }

        void turn(String id, long seq, String parent, String selected, String text, List<Reference> references,
                  Set<String> dependencies) {
            var question = new Question(text, "digest-" + id, parent, selected, Path.empty(), 1,
                    null, references, null, null);
            turns.put(id, new Turn(id, seq, "key-" + id, access.encode(question)));
            attempt(id, selected, dependencies);
        }

        void attempt(String turn, String attempt, Set<String> dependencies) {
            attempts.put(new Ref("c", turn, attempt), new Attempt(turn, attempt, 0,
                    access.encode(new Run(new Basis("tag", "requirements"), "completed", 0, dependencies, "answer", null, 0))));
        }

        void assertReadOnly() {
            verify(store, never()).write(any(), any(), any());
            verify(store, never()).create(any(), any(), any());
        }
    }
}
