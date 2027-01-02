package io.tapstate.control.core;

import io.tapstate.control.restapi.ConversationJson;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.AiConversationStore;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.AiConversationStore.Scope;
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
            "author", null, mock(ConversationAssistant.class, CALLS_REAL_METHODS), new ConversationJson(json), Locale.ENGLISH, () -> {});

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"completed", "failed", "cancelled", "interrupted"})
    void terminalSettlementRetainsAttemptDependenciesAndTheTerminalFrame(String state) {
        var db = mock(Write.class);
        var dependencies = java.util.stream.IntStream.range(0, 800)
                .mapToObj(i -> "table-" + i + "-" + "x".repeat(240)).collect(java.util.stream.Collectors.toSet());
        var path = Path.empty().advance("t", "main", null);
        var head = Head.empty(null, "digest").progress(1, path,
                new Generation("t", "1", "running"), dependencies, 90);
        var h = new Header("c", "key", 2, 1, access.encode(head));
        var run = new Run(new Basis("tag", "requirements"), "running", 4, dependencies, "answer", null, 120);
        var attempt = new Attempt("t", "1", 100, access.encode(run));
        when(db.attempt("c", "t", "1")).thenReturn(Optional.of(attempt));
        when(db.turn("c", "t")).thenReturn(Optional.of(new Turn("t", 1, "key", access.encode(
                new Question("Question", "digest", null, "1", path, 2, null, List.of(), null, null)))));
        Header terminalHeader;
        Attempt terminalAttempt;
        Part terminal;
        long released;
        if ("interrupted".equals(state)) {
            var result = ConversationRecovery.interrupt(new ConversationJson(json), new Expired(h, attempt), 100);
            terminalHeader = result.header();
            terminalAttempt = result.attempt();
            terminal = result.terminal();
            released = result.releaseBytes();
        } else {
            terminalHeader = ConversationTurns.terminate(access, db, h, head, state,
                    "failed".equals(state) ? AiProviderService.error(ControlError.AI_PROVIDER_FAILED) : null);
            var saved = org.mockito.ArgumentCaptor.forClass(Attempt.class);
            var frame = org.mockito.ArgumentCaptor.forClass(Part.class);
            var delta = org.mockito.ArgumentCaptor.forClass(Long.class);
            verify(db).save(eq("c"), saved.capture());
            verify(db).append(eq("c"), frame.capture());
            verify(db).reserve(eq("c"), eq(-1), delta.capture());
            terminalAttempt = saved.getValue();
            terminal = frame.getValue();
            released = -delta.getValue();
        }
        long retained = run.bytes() + terminalAttempt.data().getBytes(java.nio.charset.StandardCharsets.UTF_8).length
                + terminal.data().getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
        assertThat(retained).isGreaterThan(190_000);
        assertThat(released).isEqualTo(ConversationTurns.ALLOWANCE - retained).isNotNegative();
        assertThat(access.head(terminalHeader).bytes()).isEqualTo(head.bytes() + retained);
        assertThat(access.run(terminalAttempt).state()).isEqualTo(state);
        assertThat(access.run(terminalAttempt).bytes()).isEqualTo(run.bytes());
        assertThatThrownBy(() -> ConversationTurns.terminate(access, db, terminalHeader,
                access.head(terminalHeader), state, null)).isInstanceOf(TapstateException.class);
        if (!"interrupted".equals(state)) verify(db, times(1)).reserve(eq("c"), eq(-1), anyLong());
    }

    @Test void attemptBudgetRejectsOversizedDependenciesBeforeTheyCanBeRetained() {
        var dependencies = java.util.stream.IntStream.range(0, 4224)
                .mapToObj(i -> "table-" + i + "-" + "x".repeat(250)).collect(java.util.stream.Collectors.toSet());
        var oversized = new Run(new Basis("tag", "requirements"), "running", 2, dependencies, "answer", null, 120);
        assertThatThrownBy(() -> ConversationTurns.checkBudget(access, "c", "t", "1", oversized))
                .isInstanceOfSatisfying(TapstateException.class,
                        ex -> assertThat(ex.code()).isEqualTo(ControlError.AI_ATTEMPT_STORAGE_LIMIT));
        var nearLimit = new Run(oversized.basis(), "running", 2048, Set.of(), "answer", null,
                ConversationTurns.ALLOWANCE - 100);
        assertThatThrownBy(() -> ConversationTurns.checkBudget(access, "c", "t", "1", nearLimit))
                .isInstanceOf(TapstateException.class);
        ConversationTurns.checkBudget(access, "c", "t", "1", new Run(oversized.basis(), "accepted", 0,
                Set.of(), null, null, 0));
    }

    @Test void localDecisionChargesItsAttemptAndBothFramesExactlyOnce() {
        var fixture = new QuotaFixture();
        var original = new Question("Design orders", "digest", null, "1", fixture.path, 2, null, List.of(), null, null);
        when(fixture.db.turn("c", "t")).thenReturn(Optional.of(new Turn("t", 1, "original", access.encode(original))));
        var request = new ConversationTurns.Submit("confirm", 2, "main", "pipeline-assist", 1,
                fixture.basis.tag(), null, null, null, null, null,
                new ConversationTurns.Decision("confirm", "t", "1", null), List.of());
        var result = new ConversationTurns(fixture.scoped).accept("c", request);
        assertThat(result.dispatch()).isFalse();
        long expected = fixture.turns.values().stream().mapToLong(t -> ConversationTurns.bytes(t.data())).sum()
                + fixture.attempts.values().stream().filter(a -> !a.turn().equals("t"))
                        .mapToLong(a -> ConversationTurns.bytes(a.data())).sum()
                + fixture.parts.stream().mapToLong(p -> ConversationTurns.bytes(p.data())).sum();
        assertThat(fixture.used).isEqualTo(expected);
        assertThat(fixture.parts).hasSize(2);
        assertThat(fixture.active).isZero();
        assertThat(new ConversationTurns(fixture.scoped).accept("c", request).dispatch()).isFalse();
        assertThat(fixture.used).isEqualTo(expected);
    }

    @Test void failedAndInterruptedRetriesRetainTheirMetadataAndChargeOnlyNewReceipts() {
        for (String state : List.of("failed", "interrupted")) {
            var fixture = new QuotaFixture();
            var dependencies = java.util.stream.IntStream.range(0, 800).mapToObj(i -> "d" + i + "x".repeat(240))
                    .collect(java.util.stream.Collectors.toSet());
            fixture.header = new Header("c", "key", 2, 100, access.encode(Head.empty(null, "digest").progress(1,
                    fixture.path, new Generation("t", "1", state), dependencies, 0)));
            fixture.attempts.put("t/1", new Attempt("t", "1", 0, access.encode(new Run(fixture.basis, state, 2,
                    dependencies, null, null, 80))));
            var question = new Question("Design", "digest", null, "1", fixture.path, 2, null, List.of(), null, null);
            when(fixture.db.turn("c", "t")).thenReturn(Optional.of(new Turn("t", 1, "first", access.encode(question))));
            var turns = new ConversationTurns(fixture.scoped);
            var action = new ConversationTurns.Action("retry", "1", 2);
            var accepted = turns.action("c", "t", action, true);
            long reserved = fixture.used;
            assertThat(fixture.receipts).hasSize(1);
            assertThat(reserved).isEqualTo(ConversationTurns.ALLOWANCE
                    + 512 + "retry".length() + ConversationTurns.bytes(fixture.receipts.get("retry")));
            assertThat(turns.action("c", "t", action, true).dispatch()).isFalse();
            assertThat(fixture.used).isEqualTo(reserved);
            fixture.header = ConversationTurns.terminate(fixture.scoped, fixture.db, fixture.header,
                    fixture.scoped.head(fixture.header), "failed", AiProviderService.error(ControlError.AI_PROVIDER_FAILED));
            long retained = fixture.used;
            assertThat(retained).isGreaterThan(190_000);
            assertThat(fixture.active).isZero();
            fixture.limit = retained + ConversationTurns.ALLOWANCE - 1;
            var retry = new ConversationTurns.Action("retry-2", accepted.result().attemptId(), fixture.header.version());
            assertThatThrownBy(() -> turns.action("c", "t", retry, true)).isInstanceOf(TapstateException.class);
            assertThat(fixture.used).isEqualTo(retained);
            assertThat(fixture.scoped.head(fixture.header).generation().state()).isEqualTo("failed");
            assertThat(fixture.attempts).hasSize(2);
        }
    }

    @Test void stopAtTheAttemptBudgetChargesOneReceiptAndPreservesPreviouslyRetainedBytes() {
        var fixture = new QuotaFixture();
        long low = 0;
        long high = ConversationTurns.ALLOWANCE;
        while (low < high) {
            long middle = (low + high + 1) / 2;
            var run = new Run(fixture.basis, "running", 4, Set.of(), "answer", null, middle);
            try { ConversationTurns.checkBudget(fixture.scoped, "c", "t", "1", run); low = middle; }
            catch (TapstateException limit) { high = middle - 1; }
        }
        var run = new Run(fixture.basis, "running", 4, Set.of(), "answer", null, low);
        long previousRetained = 123_456;
        fixture.used = previousRetained + ConversationTurns.ALLOWANCE;
        fixture.limit = fixture.used;
        fixture.active = 1;
        fixture.header = new Header("c", "key", 2, 100, access.encode(Head.empty(null, "digest").progress(1,
                fixture.path, new Generation("t", "1", "running"), Set.of(), previousRetained)));
        fixture.attempts.put("t/1", new Attempt("t", "1", ConversationTurns.deadline(), access.encode(run)));
        String key = "s".repeat(128);
        var request = new ConversationTurns.Action(key, "1", 2);
        var stopped = new ConversationTurns(fixture.scoped).action("c", "t", request, false);
        assertThat(stopped.result().state()).isEqualTo("cancelled");
        assertThat(fixture.active).isZero();
        String receipt = fixture.receipts.get(key);
        long retainedAttempt = run.bytes() + ConversationTurns.bytes(fixture.attempts.get("t/1").data())
                + ConversationTurns.bytes(fixture.parts.getLast().data());
        long receiptPayload = ConversationTurns.bytes(receipt);
        assertThat(fixture.used).isEqualTo(previousRetained + retainedAttempt + receiptPayload + 512 + key.length())
                .isLessThanOrEqualTo(fixture.limit);
        assertThat(fixture.scoped.head(fixture.header).bytes()).isEqualTo(previousRetained + retainedAttempt + receiptPayload);
        long settled = fixture.used;
        assertThat(new ConversationTurns(fixture.scoped).action("c", "t", request, false).dispatch()).isFalse();
        assertThat(fixture.used).isEqualTo(settled);
        assertThat(fixture.parts).hasSize(1);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void completedTurnSettlementCountsTheSignedProposalRewriteDelta(boolean grow) {
        var fixture = new QuotaFixture();
        var dependencies = java.util.stream.IntStream.range(0, 1000).mapToObj(i -> "table-" + i + "x".repeat(240))
                .collect(java.util.stream.Collectors.toSet());
        var selections = List.of(new Reference("sales", "orders"));
        var large = new Proposal("large", "t", "1", 4, 1, fixture.basis, dependencies, selections, "binding", Map.of());
        var small = new Proposal("small", "t", "1", 4, 1, fixture.basis, Set.of(), List.of(), "binding", Map.of());
        var beforePath = fixture.path.result(grow ? small : large, false);
        var afterPath = fixture.path.result(grow ? large : small, false);
        var question = new Question("Design", "digest", null, "1", beforePath, 2, null, List.of(), null, null);
        var original = new Turn("t", 1, "first", access.encode(question));
        fixture.turns.put("first", original);
        when(fixture.db.turn("c", "t")).thenAnswer(call -> Optional.of(fixture.turns.get("first")));
        var run = new Run(fixture.basis, "running", 4, dependencies, "proposal", null, 120);
        fixture.attempts.put("t/1", new Attempt("t", "1", ConversationTurns.deadline(), access.encode(run)));
        long previous = 123_456 + ConversationTurns.bytes(original.data());
        fixture.header = new Header("c", "key", 2, 100, access.encode(Head.empty(null, "digest").progress(1,
                afterPath, new Generation("t", "1", "running"), dependencies, previous)));
        fixture.used = previous + ConversationTurns.ALLOWANCE;
        fixture.limit = fixture.used;
        fixture.active = 1;
        fixture.header = fixture.scoped.write(db -> ConversationTurns.terminate(fixture.scoped, db, fixture.header,
                fixture.scoped.head(fixture.header), "completed", null));
        var rewritten = fixture.turns.get("first");
        long turnDelta = ConversationTurns.bytes(rewritten.data()) - ConversationTurns.bytes(original.data());
        assertThat(Math.abs(turnDelta)).isGreaterThan(240_000);
        assertThat(turnDelta > 0).isEqualTo(grow);
        long retainedAttempt = run.bytes() + ConversationTurns.bytes(fixture.attempts.get("t/1").data())
                + ConversationTurns.bytes(fixture.parts.getLast().data());
        assertThat(fixture.used).isEqualTo(previous + retainedAttempt + turnDelta).isLessThanOrEqualTo(fixture.limit);
        assertThat(fixture.scoped.head(fixture.header).bytes()).isEqualTo(fixture.used);
        assertThat(fixture.active).isZero();
        assertThat(fixture.scoped.question(rewritten).path().proposal()).isEqualTo(grow ? large : small);
    }

    @Test void retrySelectionGrowthAtTheDigitBoundaryIsChargedOnlyOnce() {
        var fixture = new QuotaFixture();
        var question = new Question("Design", "digest", null, "9", fixture.path, 2, null, List.of(), null, null);
        fixture.turns.put("first", new Turn("t", 1, "first", access.encode(question)));
        when(fixture.db.turn("c", "t")).thenAnswer(call -> Optional.of(fixture.turns.get("first")));
        fixture.attempts.put("t/9", new Attempt("t", "9", 0, access.encode(
                new Run(fixture.basis, "failed", 2, Set.of(), null, null, 80))));
        fixture.header = new Header("c", "key", 2, 100, access.encode(Head.empty(null, "digest").progress(1,
                fixture.path, new Generation("t", "9", "failed"), Set.of(), 1000)));
        fixture.used = 1000;
        var request = new ConversationTurns.Action("retry-ten", "9", 2);
        var turns = new ConversationTurns(fixture.scoped);
        assertThat(turns.action("c", "t", request, true).result().attemptId()).isEqualTo("10");
        assertThat(fixture.scoped.question(fixture.turns.get("first")).selected()).isEqualTo("10");
        String receipt = fixture.receipts.get("retry-ten");
        assertThat(fixture.used).isEqualTo(1000 + ConversationTurns.ALLOWANCE + 1
                + AiConversationStore.receiptBytes("retry-ten", receipt));
        assertThat(fixture.scoped.head(fixture.header).bytes()).isEqualTo(1000 + 1 + ConversationTurns.bytes(receipt));
        long charged = fixture.used;
        assertThat(turns.action("c", "t", request, true).dispatch()).isFalse();
        assertThat(fixture.used).isEqualTo(charged);
    }

    @Test void oversizedProposalTurnRewriteFailsWithoutStrandingTheWorkerOrLosingPriorUsage() throws Exception {
        var fixture = new QuotaFixture();
        var tables = java.util.stream.IntStream.range(0, 2300).mapToObj(i -> "table" + i + "x".repeat(245))
                .collect(java.util.stream.Collectors.toSet());
        var dependencies = ConversationDependencies.capture(Set.of("sales"), Map.of("sales", tables));
        when(fixture.assistant.authorizedContext(any(), anyList(), anyMap(), anyMap(), anyList(), any())).thenReturn(Map.of());
        when(fixture.assistant.dependencies(any(), anyMap())).thenReturn(dependencies);
        var draft = mock(PipelineDraft.class);
        when(draft.revision()).thenReturn(1L);
        when(draft.publishedDraftRevision()).thenReturn(null);
        when(fixture.drafts.find("orders-sync")).thenReturn(Optional.of(draft));
        var question = new Question("Design", "digest", null, "1", fixture.path, 2, null, List.of(), null, null);
        var original = new Turn("t", 1, "first", access.encode(question));
        fixture.turns.put("first", original);
        when(fixture.db.turn("c", "t")).thenAnswer(call -> Optional.of(fixture.turns.get("first")));
        long previous = 123_456 + ConversationTurns.bytes(original.data());
        fixture.header = new Header("c", "key", 2, 100, access.encode(Head.empty(null, "digest").progress(1,
                fixture.path, new Generation("t", "1", "accepted"), Set.of(), previous)));
        fixture.attempts.put("t/1", new Attempt("t", "1", ConversationTurns.deadline(), access.encode(
                new Run(fixture.basis, "accepted", 0, Set.of(), null, null, 0))));
        fixture.used = previous + ConversationTurns.ALLOWANCE;
        fixture.limit = fixture.used;
        fixture.active = 1;
        var ended = new java.util.concurrent.CountDownLatch(1);
        doAnswer(call -> {
            fixture.header = call.getArgument(0);
            if (!fixture.scoped.head(fixture.header).generation().active()) ended.countDown();
            return null;
        }).when(fixture.db).update(any(), anyLong());
        var called = new java.util.concurrent.atomic.AtomicInteger();
        ConversationAssistant.Generator generator = (base, history, text, context, locale, guard, events) -> {
            called.incrementAndGet();
            events.accept(Map.of("type", "data-proposal", "data", Map.of("baseRevision", 1)));
            events.accept(Map.of("type", "finish"));
        };
        new ConversationWorker(fixture.scoped, new ConversationTurns.Accepted("c", "t", "1", "accepted", 2)).launch(generator);
        assertThat(ended.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        assertThat(called).hasValue(1);
        assertThat(fixture.scoped.head(fixture.header).generation().state()).isEqualTo("failed");
        assertThat(fixture.active).isZero();
        assertThat(fixture.turns.get("first")).isEqualTo(original);
        assertThat(fixture.parts).noneSatisfy(part -> assertThat(access.fields(part.data())).containsEntry("type", "data-proposal"));
        assertThat(access.fields(fixture.parts.getLast().data())).containsEntry("state", "failed")
                .containsEntry("code", ControlError.AI_ATTEMPT_STORAGE_LIMIT.code());
        var failed = fixture.scoped.run(fixture.attempts.get("t/1"));
        long retained = failed.bytes() + ConversationTurns.bytes(fixture.attempts.get("t/1").data())
                + ConversationTurns.bytes(fixture.parts.getLast().data());
        assertThat(fixture.used).isEqualTo(previous + retained).isLessThanOrEqualTo(fixture.limit);
        assertThat(fixture.scoped.head(fixture.header).bytes()).isEqualTo(fixture.used);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void wireBudgetSelectionIsDurableAndRetainsItsOriginalGoal(boolean followup) throws Exception {
        var fixture = new QuotaFixture();
        var catalog = List.of(Map.of("sourceId", "unused", "tables", List.of(Map.of("name", "orders"))));
        when(fixture.assistant.authorizedContext(any(), anyList(), anyMap(), anyMap(), anyList(), any()))
                .thenReturn(Map.of("proposalEnabled", true, "sources", catalog));
        when(fixture.assistant.dependencies(any(), anyMap())).thenAnswer(call -> {
            Map<String, Object> context = call.getArgument(1);
            return catalog.equals(context.get("sources")) ? Set.of("dst", "unused") : Set.of("dst");
        });
        var draft = mock(PipelineDraft.class);
        when(draft.revision()).thenReturn(1L);
        when(draft.publishedDraftRevision()).thenReturn(null);
        when(fixture.drafts.find("orders-sync")).thenReturn(Optional.of(draft));
        String prior = followup ? "original" : null;
        var question = new Question("Design", "digest", null, "1", fixture.path, 2, null, List.of(), null, prior);
        when(fixture.db.turn("c", "t")).thenReturn(Optional.of(new Turn("t", 1, "first", access.encode(question))));
        if (followup) {
            var original = new Question("Design the original order model", "digest", null, "1", fixture.path,
                    2, null, List.of(), null, null);
            when(fixture.db.turn("c", "original")).thenReturn(Optional.of(new Turn("original", 0, "goal", access.encode(original))));
            fixture.attempts.put("original/1", new Attempt("original", "1", 0, access.encode(
                    new Run(fixture.basis, "completed", 2, Set.of(), "input_required", null, 100))));
            when(fixture.db.parts("c", "original", "1", 0, 2, 2049)).thenReturn(List.of(
                    new Part("original", "1", 1, access.encode(Map.of("type", "data-status", "data",
                            Map.of("state", "needs-input", "reason", "select-tables", "originTurnId", "original")))),
                    new Part("original", "1", 2, access.encode(Map.of("type", "finish", "state", "completed")))));
        }
        fixture.header = new Header("c", "key", 2, 100, access.encode(Head.empty(null, "digest").progress(1,
                fixture.path, new Generation("t", "1", "accepted"), Set.of(), 0)));
        fixture.attempts.put("t/1", new Attempt("t", "1", ConversationTurns.deadline(), access.encode(
                new Run(fixture.basis, "accepted", 0, Set.of(), null, null, 0))));
        fixture.used = ConversationTurns.ALLOWANCE;
        fixture.active = 1;
        var ended = new java.util.concurrent.CountDownLatch(1);
        doAnswer(call -> {
            fixture.header = call.getArgument(0);
            if (!fixture.scoped.head(fixture.header).generation().active()) ended.countDown();
            return null;
        }).when(fixture.db).update(any(), anyLong());
        var generator = mock(ConversationAssistant.Generator.class);
        when(generator.reducedContext(anyString(), anyMap())).thenAnswer(call ->
                Optional.of(AssistantContextSelection.mandatory(call.getArgument(1))));
        new ConversationWorker(fixture.scoped, new ConversationTurns.Accepted("c", "t", "1", "accepted", 2)).launch(generator);
        assertThat(ended.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        var run = fixture.scoped.run(fixture.attempts.get("t/1"));
        assertThat(run.state()).isEqualTo("completed");
        assertThat(run.outcome()).isEqualTo("input_required");
        verify(generator).reducedContext(eq("Design"), anyMap());
        verifyNoMoreInteractions(generator);
        assertThat(fixture.active).isZero();
        var status = fixture.parts.stream().map(part -> access.fields(part.data()))
                .filter(frame -> "data-status".equals(frame.get("type"))).findFirst().orElseThrow();
        assertThat(ConversationCodec.object(status.get("data")))
                .containsEntry("reason", "select-tables").containsEntry("originTurnId", followup ? "original" : "t");
        assertThat(access.fields(fixture.parts.getLast().data())).containsEntry("state", "completed");
        when(fixture.db.parts("c", "t", "1", 0, run.through(), 2049)).thenReturn(List.copyOf(fixture.parts));
        when(fixture.assistant.sourceSnapshot()).thenAnswer(call ->
                ConversationStoreFixture.visibility(ids -> !ids.contains("unused")));
        var choice = new ConversationTurns.Submit("choose", fixture.header.version(), "main", "pipeline-assist", 1,
                fixture.basis.tag(), "Use orders", null, null, null, null, null, List.of(new Reference("src", "orders")));
        assertThat(new ConversationTurns(fixture.scoped).accept("c", choice).dispatch()).isTrue();
        assertThat(run.dependencies()).containsExactly("dst");
        verify(fixture.db, never()).replaceDraft(any());
    }

    @Test void oversizedWorkerMetadataFailsWithoutCallingTheProviderOrStrandingTheAttempt() throws Exception {
        var fixture = new QuotaFixture();
        var tables = java.util.stream.IntStream.range(0, 4000).mapToObj(i -> "table" + i + "x".repeat(245))
                .collect(java.util.stream.Collectors.toSet());
        var dependencies = ConversationDependencies.capture(Set.of("sales"), Map.of("sales", tables));
        when(fixture.assistant.authorizedContext(any(), anyList(), anyMap(), anyMap(), anyList(), any())).thenReturn(Map.of());
        when(fixture.assistant.dependencies(any(), anyMap())).thenReturn(dependencies);
        var draft = mock(PipelineDraft.class);
        when(draft.revision()).thenReturn(1L);
        when(draft.publishedDraftRevision()).thenReturn(null);
        when(fixture.drafts.find("orders-sync")).thenReturn(Optional.of(draft));
        var question = new Question("Design", "digest", null, "1", fixture.path, 2, null, List.of(), null, null);
        when(fixture.db.turn("c", "t")).thenReturn(Optional.of(new Turn("t", 1, "first", access.encode(question))));
        fixture.header = new Header("c", "key", 2, 100, access.encode(Head.empty(null, "digest").progress(1,
                fixture.path, new Generation("t", "1", "accepted"), Set.of(), 0)));
        fixture.attempts.put("t/1", new Attempt("t", "1", ConversationTurns.deadline(), access.encode(
                new Run(fixture.basis, "accepted", 0, Set.of(), null, null, 0))));
        fixture.used = ConversationTurns.ALLOWANCE;
        fixture.active = 1;
        var ended = new java.util.concurrent.CountDownLatch(1);
        doAnswer(call -> {
            fixture.header = call.getArgument(0);
            if (!fixture.scoped.head(fixture.header).generation().active()) ended.countDown();
            return null;
        }).when(fixture.db).update(any(), anyLong());
        var generator = mock(ConversationAssistant.Generator.class);
        new ConversationWorker(fixture.scoped, new ConversationTurns.Accepted("c", "t", "1", "accepted", 2)).launch(generator);
        assertThat(ended.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        assertThat(fixture.scoped.head(fixture.header).generation().state()).isEqualTo("failed");
        assertThat(fixture.active).isZero();
        assertThat(fixture.scoped.run(fixture.attempts.get("t/1")).dependencies()).isEmpty();
        var terminal = access.fields(fixture.parts.getLast().data());
        assertThat(terminal).containsEntry("state", "failed");
        assertThat(terminal).containsEntry("code", ControlError.AI_ATTEMPT_STORAGE_LIMIT.code());
        var message = io.tapstate.messages.MessageCatalog.bundled().render(
                (String) terminal.get("code"), Map.of(), Locale.ENGLISH);
        assertThat(message.message()).contains("storage limit").doesNotContain("provider");
        assertThat(fixture.used).isBetween(1L, 2000L);
        verify(generator).reducedContext(eq("Design"), anyMap());
        verifyNoMoreInteractions(generator);
    }

    @Test void correctingAnInvalidCandidateAddsInputsWithoutDiscardingCompanions() {
        var orders = new Reference("src", "orders");
        var customers = new Reference("src", "customers");
        var feedback = new ConversationClarification(Map.of(), List.of(), List.of(orders));
        assertThat(feedback.scope(List.of(customers))).containsExactlyInAnyOrder(orders, customers);
        assertThat(feedback.scope(List.of(orders, customers))).containsExactlyInAnyOrder(orders, customers);
    }

    @Test void acceptedReferenceReplayNeedsAuthorizationButNotSchemaDiscovery() {
        var f = new QuotaFixture();
        when(f.assistant.sourceSnapshot()).thenAnswer(call -> ConversationStoreFixture.visibility(ignored -> true));
        var draft = mock(PipelineDraft.class);
        when(draft.revision()).thenReturn(1L);
        when(draft.publishedDraftRevision()).thenReturn(null);
        when(f.drafts.find("orders-sync")).thenReturn(Optional.of(draft));
        var refs = List.of(new Reference("src", "orders"));
        var request = new ConversationTurns.Submit("design", 2, "main", "pipeline-assist", 1,
                f.basis.tag(), "Design orders", null, null, null, null, null, refs);
        var turns = new ConversationTurns(f.scoped);
        var first = turns.accept("c", request);
        assertThat(first.dispatch()).isTrue();
        doThrow(ConversationState.missing()).when(f.assistant).checkReferences(draft, refs, Map.of());
        var replay = turns.accept("c", request);
        assertThat(replay.result()).isEqualTo(first.result());
        assertThat(replay.dispatch()).isFalse();
        verify(f.assistant, times(1)).checkReferences(draft, refs, Map.of());
        when(f.assistant.sourceSnapshot()).thenAnswer(call -> ConversationStoreFixture.visibility(ignored -> false));
        assertThatThrownBy(() -> turns.accept("c", request)).isInstanceOfSatisfying(TapstateException.class,
                e -> assertThat(e.code()).isEqualTo(ControlError.AI_CONVERSATION_NOT_FOUND));
        assertThat(f.turns).hasSize(1);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"discovery", "commit", "retry", "stop", "reject", "restart"})
    void tableRevocationCannotCommitAnActionOrChargeTheConversation(String operation) {
        var f = new QuotaFixture();
        var granted = new java.util.concurrent.atomic.AtomicBoolean(true);
        when(f.assistant.sourceSnapshot()).thenAnswer(call -> {
            boolean visible = granted.get();
            return ConversationStoreFixture.visibility(ids -> visible);
        });
        var dependencies = ConversationDependencies.capture(Set.of("src"), Map.of("src", Set.of("orders")));
        String state = switch (operation) {
            case "stop" -> "running";
            case "retry" -> "failed";
            default -> "completed";
        };
        var path = f.path;
        if ("reject".equals(operation)) path = path.result(new Proposal("p", "t", "1", 1, 1, f.basis, dependencies, List.of(), "binding", Map.of()), false);
        var question = new Question("Design", "digest", null, "1", path, 2, null, List.of(), null, null);
        when(f.db.turn("c", "t")).thenReturn(Optional.of(new Turn("t", 1, "first", access.encode(question))));
        f.header = new Header("c", "key", 2, 100, access.encode(Head.empty(null, "digest").progress(1, path,
                new Generation("t", "1", state), Set.of(), 0)));
        f.attempts.put("t/1", new Attempt("t", "1", 0, access.encode(new Run(f.basis, state, 2, dependencies, null, null, 80))));
        var before = Map.copyOf(f.attempts);
        var draft = mock(PipelineDraft.class);
        when(draft.revision()).thenReturn(1L);
        when(draft.publishedDraftRevision()).thenReturn(null);
        when(f.drafts.find("orders-sync")).thenReturn(Optional.of(draft));
        var refs = List.of(new Reference("src", "orders"));
        var input = new ConversationTurns.Submit("design", 2, "main", "pipeline-assist", 1,
                f.basis.tag(), "Design orders", null, null, null, null, null, refs);
        if ("discovery".equals(operation))
            doAnswer(call -> { granted.set(false); return null; }).when(f.assistant).checkReferences(draft, refs, Map.of());
        else if ("restart".equals(operation)) f.beforeRetry = () -> granted.set(false);
        else f.beforeCommit = () -> granted.set(false);
        var turns = new ConversationTurns(f.scoped);
        var action = new ConversationTurns.Action("key", "1", 2);
        assertThatThrownBy(() -> {
            switch (operation) {
                case "retry", "stop" -> turns.action("c", "t", action, "retry".equals(operation));
                case "reject" -> new ConversationReview(f.scoped).reject("c", "p", new ConversationReview.Reject(2, "key"));
                default -> turns.accept("c", input);
            }
        }).isInstanceOfSatisfying(TapstateException.class, failure ->
                assertThat(failure.code()).isEqualTo(ControlError.AI_CONVERSATION_NOT_FOUND));
        assertThat(granted).isFalse();
        assertThat(f.header.version()).isEqualTo(2);
        assertThat(f.used).isZero();
        assertThat(f.active).isZero();
        assertThat(f.receipts).isEmpty();
        assertThat(f.attempts).isEqualTo(before);
        assertThat(f.turns).isEmpty();
        assertThat(f.parts).isEmpty();
    }

    private final class QuotaFixture {
        final Write db = mock(Write.class);
        final AiConversationStore store = mock(AiConversationStore.class);
        final ConversationAssistant assistant = mock(ConversationAssistant.class, CALLS_REAL_METHODS);
        final PipelineDraftService drafts = mock(PipelineDraftService.class);
        final ConversationAccess scoped = new ConversationAccess(store, access.scope(), "author", drafts,
                assistant, new ConversationJson(json), Locale.ENGLISH, () -> {});
        final Path path = Path.empty().advance("t", "main", null);
        final Basis basis;
        Header header;
        long used;
        int active;
        long limit = Long.MAX_VALUE;
        Runnable beforeCommit = () -> {};
        Runnable beforeRetry;
        final Map<String,Attempt> attempts = new java.util.HashMap<>();
        final Map<String,Turn> turns = new java.util.HashMap<>();
        final Map<String,String> receipts = new java.util.HashMap<>();
        final java.util.ArrayList<Part> parts = new java.util.ArrayList<>();
        QuotaFixture() {
            var now = java.time.Instant.EPOCH;
            when(db.draft()).thenReturn(new PipelineDraftSummary("orders-sync", PipelineDraft.Mode.WIZARD,
                    "Orders", "", 1L, null, null, null, now, now, "author"));
            when(db.epoch()).thenReturn("epoch");
            when(assistant.sourceSnapshot()).thenAnswer(call -> ConversationStoreFixture.visibility(ignored -> true));
            when(store.read(eq(access.scope()), any())).thenAnswer(call -> {
                java.util.function.Function<Read,?> read = call.getArgument(1);
                return read.apply(db);
            });
            basis = scoped.basis(db, path);
            header = new Header("c", "key", 2, 100, scoped.encode(Head.empty(null, "digest").progress(1, path,
                    new Generation("t", "1", "completed"), Set.of(), 0)));
            attempts.put("t/1", new Attempt("t", "1", 0, scoped.encode(new Run(basis, "completed", 2,
                    Set.of(), "answer", null, 80))));
            when(store.write(eq(access.scope()), any(), any())).thenAnswer(call -> {
                java.util.function.Function<Write,?> write = call.getArgument(2);
                Runnable guard = call.getArgument(1);
                if (beforeRetry != null) {
                    var retry = beforeRetry;
                    beforeRetry = null;
                    var conflict = new IllegalStateException("transient write conflict");
                    assertThatThrownBy(() -> store.write(access.scope(), guard, transaction -> {
                        write.apply(transaction);
                        throw conflict;
                    })).isSameAs(conflict);
                    retry.run();
                }
                guard.run();
                Header previousHeader = header;
                long previousUsed = used;
                int previousActive = active;
                var previousAttempts = new java.util.HashMap<>(attempts);
                var previousTurns = new java.util.HashMap<>(turns);
                var previousReceipts = new java.util.HashMap<>(receipts);
                var previousParts = new java.util.ArrayList<>(parts);
                try {
                    var result = write.apply(db);
                    beforeCommit.run();
                    guard.run();
                    return result;
                }
                catch (RuntimeException failure) {
                    header = previousHeader; used = previousUsed; active = previousActive;
                    attempts.clear(); attempts.putAll(previousAttempts);
                    turns.clear(); turns.putAll(previousTurns);
                    receipts.clear(); receipts.putAll(previousReceipts);
                    parts.clear(); parts.addAll(previousParts);
                    throw failure;
                }
            });
            when(db.header("c")).thenAnswer(call -> Optional.of(header));
            when(db.attempt(eq("c"), anyString(), anyString())).thenAnswer(call ->
                    Optional.ofNullable(attempts.get(call.getArgument(1) + "/" + call.getArgument(2))));
            when(db.receipt(eq("c"), anyString())).thenAnswer(call -> Optional.ofNullable(receipts.get(call.getArgument(1))));
            when(db.submitted(eq("c"), anyString())).thenAnswer(call -> Optional.ofNullable(turns.get(call.getArgument(1))));
            doAnswer(call -> { header = call.getArgument(0); return null; }).when(db).update(any(), anyLong());
            doAnswer(call -> { Attempt a = call.getArgument(1); attempts.put(a.turn() + "/" + a.id(), a); return null; })
                    .when(db).save(eq("c"), any(Attempt.class));
            doAnswer(call -> { Turn t = call.getArgument(1); turns.put(t.clientKey(), t); return null; })
                    .when(db).append(eq("c"), any(Turn.class));
            doAnswer(call -> { Turn t = call.getArgument(1); turns.put(t.clientKey(), t); return null; })
                    .when(db).select(eq("c"), any(Turn.class));
            doAnswer(call -> { parts.add(call.getArgument(1)); return null; }).when(db).append(eq("c"), any(Part.class));
            doAnswer(call -> {
                String key = call.getArgument(1);
                String receipt = call.getArgument(2);
                db.reserve("c", 0, AiConversationStore.receiptBytes(key, receipt));
                receipts.put(key, receipt);
                return null;
            }).when(db).recordReceipt(eq("c"), anyString(), anyString());
            doAnswer(call -> {
                long delta = call.getArgument(2);
                if (used + delta > limit) throw AiProviderService.error(ControlError.STORAGE_QUOTA_EXCEEDED);
                used += delta;
                active += (int) call.getArgument(1);
                return null;
            }).when(db).reserve(eq("c"), anyInt(), anyLong());
        }
    }

    @Test void concurrentDraftRevisionConflictsReplayOnlyMatchingScopedReceipts() {
        var db = mock(Read.class);
        var store = mock(AiConversationStore.class);
        var drafts = mock(io.tapstate.control.core.PipelineDraftService.class);
        var scoped = new ConversationAccess(store, access.scope(), "author", drafts, null, new ConversationJson(json), Locale.ENGLISH, () -> {});
        when(store.read(eq(access.scope()), any())).thenAnswer(call -> {
            java.util.function.Function<Read,?> read = call.getArgument(1);
            return read.apply(db);
        });
        var now = java.time.Instant.EPOCH;
        when(db.draft()).thenReturn(new PipelineDraftSummary("orders-sync", PipelineDraft.Mode.WIZARD, "Orders",
                "", 1L, null, null, null, now, now, "author"));
        when(db.header("c")).thenReturn(Optional.of(new Header("c", "create", 2, 100L, scoped.encode(Head.empty(null, "a")))));
        var proof = new ConversationReview.Proof("c", "p", "a", 2, new Basis("tag", "req"),
                scoped.digest(Map.of()), scoped.digest(Map.of()), Long.MAX_VALUE);
        when(db.unseal("apply", "token")).thenReturn(scoped.encode(proof));
        var conflict = new TapstateException(io.tapstate.control.core.PipelineDraftError.REVISION_CONFLICT,
                Map.of("id", "orders-sync"), null);
        when(drafts.find("orders-sync")).thenThrow(conflict);
        var digest = scoped.digest(List.of("apply", "tag", "token", Map.of()));
        var receipt = scoped.encode(new ConversationReview.Receipt(digest, "applied", 2, DraftVersionTag.format(2, null, null)));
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

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"before-attempt", "retry", "before-commit", "unrelated-table",
            "replace-on-retry", "replace-before-commit", "rediscovery", "logout-during-discovery"})
    void reviewedSaveRollsBackWhenTableAccessNarrowsOrConnectionChanges(String boundary) {
        var db = mock(Write.class);
        var store = mock(AiConversationStore.class);
        var drafts = mock(PipelineDraftService.class);
        var assistant = mock(ConversationAssistant.class);
        var codec = spy(new ConversationJson(json));
        doNothing().when(codec).checkMutation(any(), anyMap(), anyMap(), anyString());
        var revoked = new java.util.concurrent.atomic.AtomicBoolean();
        var scoped = new ConversationAccess(store, access.scope(), "author", drafts, assistant,
                codec, Locale.ENGLISH, () -> {
                    if (revoked.get()) throw AiProviderService.error(ControlError.UNAUTHENTICATED);
                });
        var now = java.time.Instant.EPOCH;
        var summary = new PipelineDraftSummary("orders-sync", PipelineDraft.Mode.WIZARD, "Orders",
                "", 1L, null, null, null, now, now, "author");
        var original = mock(PipelineDraft.class);
        var replacement = mock(PipelineDraft.class);
        when(original.revision()).thenReturn(1L);
        when(original.publishedDraftRevision()).thenReturn(null);
        when(replacement.publishedDraftRevision()).thenReturn(null);
        when(replacement.revision()).thenReturn(2L);
        when(db.draft()).thenReturn(summary);
        when(db.epoch()).thenReturn("epoch");
        when(drafts.find("orders-sync")).thenReturn(Optional.of(original));
        var full = new io.tapstate.core.model.SourceResource("sales", null, "mongodb", Map.of(), null,
                List.of(io.tapstate.core.model.TableRef.literal("orders"),
                        io.tapstate.core.model.TableRef.literal("customers")), null, null);
        boolean replaced = boundary.startsWith("replace-");
        var updated = new io.tapstate.core.model.SourceResource("sales", null, "mongodb",
                replaced ? Map.of("host", "new-host") : Map.of(), null,
                replaced ? full.tables() : List.of(io.tapstate.core.model.TableRef.literal(
                        "unrelated-table".equals(boundary) ? "customers" : "orders")), null, null);
        var inventory = new java.util.concurrent.atomic.AtomicReference<>(full);
        when(assistant.sourceSnapshot()).thenAnswer(call ->
                ConversationDependencies.visibility(Map.of("sales", inventory.get())));
        var dependencies = ConversationDependencies.capture(Set.of("sales"), Map.of("sales", Set.of("customers")));
        var path = Path.empty().advance("t", "main", null);
        var basis = new Basis(DraftVersionTag.format(summary), scoped.digest(List.of(path.historyFloor(), path.requirements())));
        when(db.sourceProofs(Set.of("sales"))).thenReturn(Map.of("sales", "creation-sales"));
        String connections = scoped.visibility().connectionDigest(dependencies, scoped, db);
        var proposal = new Proposal("p", "t", "1", 1, 1, basis, dependencies, List.of(),
                ConversationDependencies.proposalDigest(connections, Map.of(), Map.of(), scoped), Map.of());
        var head = Head.empty(null, "first").progress(1, path.result(proposal, false),
                new Generation("t", "1", "completed"), dependencies, 0);
        var header = new Header("c", "key", 2, 100L, scoped.encode(head));
        var attempt = new Attempt("t", "1", 0,
                scoped.encode(new Run(basis, "completed", 1, dependencies, "proposal", null, 30)));
        when(db.header("c")).thenReturn(Optional.of(header));
        when(db.attempt("c", "t", "1")).thenReturn(Optional.of(attempt));
        var candidatePart = new Part("t", "1", 1, scoped.encode(Map.of("proposalId", "p",
                "type", "data-proposal", "data", Map.of("candidateWizard", Map.of()))));
        when(db.parts("c", "t", "1", 0, 1, 1)).thenReturn(List.of(candidatePart));
        var columns = new java.util.concurrent.atomic.AtomicReference<>(List.of("id", "name", "phone"));
        var finalEvidenceRead = new java.util.concurrent.atomic.AtomicBoolean();
        when(assistant.reviewContext(any(), anyMap(), any())).thenAnswer(call -> {
            if (finalEvidenceRead.get() && "logout-during-discovery".equals(boundary)) revoked.set(true);
            return Map.of("sources", List.of(Map.of("sourceId", "sales", "tables",
                    List.of(Map.of("name", "customers", "fields", columns.get())))));
        });
        when(assistant.validateAuthorized(any(), anyMap(), anyMap(), any())).thenReturn(Map.of("valid", true));
        var body = Map.<String,Object>of();
        var proof = new ConversationReview.Proof("c", "p", "main", 2, basis, scoped.digest(body),
                scoped.digest(List.of(connections, assistant.reviewContext(original, Map.of(), proposal).get("sources"))),
                Long.MAX_VALUE);
        String encodedProof = scoped.encode(proof);
        when(db.unseal("apply", "token")).thenReturn(encodedProof);
        when(db.receipt("c", "action")).thenReturn(Optional.empty());
        when(store.read(eq(access.scope()), any())).thenAnswer(call -> {
            java.util.function.Function<Read,?> read = call.getArgument(1);
            return read.apply(db);
        });
        Object[] staged = {original, header, attempt, null};
        Object[] committed = staged.clone();
        when(drafts.saveReviewed(eq(db), eq(original), eq(replacement), eq("author"), eq(false)))
                .thenAnswer(call -> { staged[0] = replacement; return replacement; });
        doAnswer(call -> { staged[1] = call.getArgument(0); return null; }).when(db).update(any(), anyLong());
        doAnswer(call -> { staged[2] = call.getArgument(1); return null; }).when(db).save(eq("c"), any(Attempt.class));
        doAnswer(call -> { staged[3] = call.getArgument(2); return null; }).when(db).recordReceipt(eq("c"), eq("action"), anyString());
        when(store.write(eq(access.scope()), any(), any())).thenAnswer(call -> {
            Runnable guard = call.getArgument(1);
            java.util.function.Function<Write,?> write = call.getArgument(2);
            if ("before-attempt".equals(boundary)) inventory.set(updated);
            guard.run();
            Object result = write.apply(db);
            if ("retry".equals(boundary) || "replace-on-retry".equals(boundary)) {
                // Discard the first transaction's writes before replaying its callback.
                System.arraycopy(committed, 0, staged, 0, staged.length);
                inventory.set(updated);
                guard.run();
                result = write.apply(db);
            }
            finalEvidenceRead.set(true);
            if ("rediscovery".equals(boundary)) columns.set(List.of("id", "name"));
            if (boundary.endsWith("before-commit") || "unrelated-table".equals(boundary)) inventory.set(updated);
            guard.run();
            System.arraycopy(staged, 0, committed, 0, staged.length);
            return result;
        });
        if ("unrelated-table".equals(boundary)) {
            assertThat(new ConversationReview(scoped).apply(basis.tag(), "token", "action", body, replacement).saved())
                    .isSameAs(replacement);
            assertThat(committed[0]).isSameAs(replacement);
            assertThat(scoped.run((Attempt) committed[2]).disposition()).isEqualTo("applied");
            assertThat(scoped.fields((String) committed[3])).containsEntry("status", "applied");
        } else {
            assertThatThrownBy(() -> new ConversationReview(scoped).apply(basis.tag(), "token", "action", body, replacement))
                    .isInstanceOfSatisfying(TapstateException.class,
                            ex -> assertThat(ex.code()).isEqualTo("logout-during-discovery".equals(boundary)
                                    ? ControlError.UNAUTHENTICATED
                                    : replaced || "rediscovery".equals(boundary) ? changed().code() : missing().code()));
            assertThat(committed).containsExactly(original, header, attempt, null);
        }
        assertThat(ConversationDependencies.visibility(Map.of("sales", inventory.get()))
                .test(ConversationDependencies.capture(Set.of("sales"), Map.of()))).isTrue();
        if (!"before-attempt".equals(boundary)) {
            verify(drafts).saveReviewed(db, original, replacement, "author", false);
            verify(db).save(eq("c"), any(Attempt.class));
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"private-payload", "null", "{}"})
    void unreadableLeasePayloadIsCodedBeforeRecoveryCanSettleIt(String damaged) {
        var head = Head.empty(null, "digest").progress(1, Path.empty().advance("turn", "main", null),
                new Generation("turn", "1", "running"), Set.of(), 80);
        var run = new Run(new Basis("one", "none"), "running", 5, Set.of(), "answer", null, 42);
        var header = new Header("chat", "create", 4, 1, access.encode(head));
        var attempt = new Attempt("turn", "1", 90, access.encode(run));
        for (var lost : List.of(new Expired(new Header("chat", "create", 4, 1, damaged), attempt),
                new Expired(header, new Attempt("turn", "1", 90, damaged)))) {
            assertThatThrownBy(() -> ConversationRecovery.interrupt(access.json(), lost, 90))
                    .isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(error.args()).containsEntry("field", "data").containsKey("id");
                        assertThat(error.getMessage()).doesNotContain("private-payload");
                        if ("private-payload".equals(damaged)) assertThat(error.getCause()).isInstanceOf(IllegalArgumentException.class);
                    });
        }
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
        assertThatThrownBy(() -> ConversationRecovery.interrupt(new ConversationJson(json), lost, 89)).isInstanceOf(TapstateException.class);
        var end = ConversationRecovery.interrupt(new ConversationJson(json), lost, 90);
        assertThat(end.terminal().seq()).isEqualTo(6);
        assertThat(access.fields(end.terminal().data())).containsOnlyKeys("type", "state");
        assertThat(access.head(end.header()).title()).isEqualTo("Custom name");
        assertThat(access.run(end.attempt()).state()).isEqualTo("interrupted");
        assertThatThrownBy(() -> ConversationRecovery.interrupt(new ConversationJson(json), new Expired(end.header(), lost.attempt()), 91))
                .isInstanceOf(TapstateException.class);
    }

    @Test void changesToRequirementsInvalidateTheSameRevisionAndCannotBleedIntoAnEditedParent() {
        var original = Path.empty().advance("t1", "main", null);
        var basis = new Basis("one", access.digest(original.requirements()));
        var proposal = new Proposal("p", "t1", "1", 4, 1, basis, Set.of(), List.of(), "binding", Map.of());
        var confirmed = original.result(proposal, false).decide("confirm", new Requirement("r", "t1", "1"), 2);
        var newBasis = new Basis("one", access.digest(confirmed.requirements()));
        assertThat(proposalStatus(proposal, newBasis, null)).isEqualTo("stale");
        assertThat(proposalStatus(proposal, newBasis, "rejected")).isEqualTo("rejected");
        assertThat(original.requirements()).isEmpty();
        assertThat(confirmed.decide("replace", new Requirement("r","t3","1"), 4).requirements())
                .containsExactly(new Requirement("r","t3","1"));
        assertThat(confirmed.decide("withdraw", new Requirement("r","t1","1"), 5).requirements()).isEmpty();
    }

    @Test void silentProviderStillOwnsItsAttemptWhenTheTransportTimesOut() {
        var f = new QuotaFixture();
        var run = new Run(f.basis, "running", 1, Set.of(), null, null, 80);
        f.header = new Header("c", "key", 2, 100, f.scoped.encode(Head.empty(null, "digest").progress(1, f.path,
                new Generation("t", "1", "running"), Set.of(), 80)));
        f.active = 1;
        f.used = ConversationTurns.ALLOWANCE + 80L;
        long nearExpiry = System.currentTimeMillis() + 10_000;
        f.attempts.put("t/1", new Attempt("t", "1", nearExpiry, f.scoped.encode(run)));
        var worker = new ConversationWorker(f.scoped, new ConversationTurns.Accepted("c", "t", "1", "accepted", 2));
        worker.checkGeneration();
        assertThat(f.attempts.get("t/1").leaseUntil()).isGreaterThan(nearExpiry);
        assertThat(f.parts).isEmpty();
        worker.fail(AiProviderService.error(ControlError.AI_PROVIDER_FAILED));
        assertThat(f.scoped.head(f.header).generation().state()).isEqualTo("failed");
    }

    @Test void invalidAttemptCountersCannotSettleAnExpiredReservation() {
        var head = Head.empty(null, "digest").progress(1, Path.empty().advance("turn", "main", null),
                new Generation("turn", "1", "running"), Set.of(), 80);
        var header = new Header("chat", "create", 4, 1, access.encode(head));
        for (var counters : List.of(new long[]{-1, 0}, new long[]{2049, 120}, new long[]{Long.MAX_VALUE, 120},
                new long[]{1, -1}, new long[]{1, ConversationTurns.ALLOWANCE - 1},
                new long[]{1, ConversationTurns.ALLOWANCE}, new long[]{1, Long.MAX_VALUE})) {
            var run = new Run(new Basis("one", "none"), "running", counters[0], Set.of(), "answer", null, counters[1]);
            var attempt = new Attempt("turn", "1", 90, access.encode(run));
            assertThatThrownBy(() -> ConversationRecovery.interrupt(access.json(), new Expired(header, attempt), 90))
                    .isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(error.args()).containsEntry("field", "data").containsEntry("id", "turn/1");
                    });
        }
    }

    @Test void expiredFailureCannotReplaceTheInterruptionBeforeMaintenanceRuns() {
        var db = mock(Write.class);
        var store = mock(AiConversationStore.class);
        var scoped = new ConversationAccess(store, access.scope(), "author", null, null, new ConversationJson(json), Locale.ENGLISH, () -> {});
        when(store.write(eq(access.scope()), any(), any())).thenAnswer(call -> {
            java.util.function.Function<Write,?> write = call.getArgument(2);
            return write.apply(db);
        });
        when(db.epoch()).thenReturn("epoch");
        when(db.draft()).thenReturn(mock(PipelineDraftSummary.class));
        var summary = db.draft();
        when(summary.mode()).thenReturn(PipelineDraft.Mode.WIZARD);
        var running = Head.empty(null, "digest").progress(1, Path.empty().advance("turn", "main", null),
                new Generation("turn", "1", "running"), Set.of(), 80);
        when(db.header("c")).thenReturn(Optional.of(new Header("c", "key", 2, 100L, access.encode(running))));
        var run = new Run(new Basis("1", ""), "running", 1, Set.of(), null, null, 80);
        when(db.attempt("c","turn","1")).thenReturn(Optional.of(new Attempt("turn","1", 1, access.encode(run))));
        var worker = new ConversationWorker(scoped, new ConversationTurns.Accepted("c", "turn", "1", "accepted", 1));
        worker.fail(AiProviderService.error(ControlError.AI_PROVIDER_FAILED));
        verify(db).attempt("c","turn","1");
        verify(db, never()).append(anyString(), any(Part.class));
        verify(db, never()).update(any(), anyLong());
    }

    @Test void labeledCredentialsAreRejectedBeforeAdmissionOrDispatch() {
        for (String label : List.of("refresh_token", "client_secret", "refreshToken", "client-secret",
                "session_token", "db_password", "private_key", "authorization", "cookie", "credentials",
                "API key", "private key", "api   key", "set-cookie", "connection_string", "connection string", "pwd")) {
            var fixture = new QuotaFixture();
            var generator = mock(ConversationAssistant.Generator.class);
            var request = new ConversationTurns.Submit("credential", 2, "main", "pipeline-assist", 1,
                    fixture.basis.tag(), label + "=private-value", null, null, null, null, null, List.of());
            assertThatThrownBy(() -> {
                var admission = new ConversationTurns(fixture.scoped).accept("c", request);
                if (admission.dispatch()) new ConversationWorker(fixture.scoped, admission.result()).launch(generator);
            }).as(label).isInstanceOf(TapstateException.class);
            assertThat(fixture.turns).isEmpty();
            assertThat(fixture.parts).isEmpty();
            verify(fixture.store, never()).write(any(), any(), any());
            verifyNoInteractions(generator);
            assertThatThrownBy(() -> AssistantStructureInput.normalize("{\"" + label + "\":\"private-value\"}"))
                    .as(label).isInstanceOf(TapstateException.class);
        }
    }

    @Test void credentialLabelsDoNotRejectBenignFieldNamesOrProposalContent() {
        String fields = "{\"tokenCount\":3,\"secretCount\":2,\"clientId\":1,\"description\":\"<string>\"}";
        assertThat(sensitive(fields)).isFalse();
        assertThat(AssistantStructureInput.normalize(fields)).contains("tokenCount", "secretCount", "clientId");
        String proposal = "Use refresh_token as a field name and retain customer.name in the proposal.";
        var boundary = new ConversationWorker.TextBoundary();
        assertThat(boundary.accept(proposal, true)).isEqualTo(proposal);
        assertThat(sensitive(access.encode(Map.of("type", "data-proposal", "data", Map.of("description", proposal)))))
                .isFalse();
    }

    @Test void credentialChecksVisitAdjacentLabelsWithoutMatchingPartialWords() {
        assertThat(sensitive("note:password=value")).isTrue();
        assertThat(sensitive("config=api   KEY : value")).isTrue();
        assertThat(sensitive("meta:" + "x".repeat(24_000) + "cookie=value")).isFalse();
    }

    @Test void uriCredentialsAreConfinedToOneAuthority() {
        String address = "https://host:" + ":".repeat(24_000);
        assertThat(sensitive(address)).isFalse();
        assertThat(sensitive(address + "@host")).isTrue();
        assertThat(sensitive("See https://user@host:8080/path/@item or https://other")).isFalse();
        assertThat(sensitive("https://host:8080 and https://name@host")).isFalse();
    }

    @Test void oversizedTextIsALocalStorageFailureEvenWithoutAProviderRefusal() {
        var text = new ConversationWorker.TextBoundary();
        var excessive = "x".repeat(Math.toIntExact(ConversationTurns.ALLOWANCE + 1));
        assertThatThrownBy(() -> text.accept(excessive, true)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_ATTEMPT_STORAGE_LIMIT));
    }

    @Test void nonWhitespaceSentencesAreDeliveredBeforeTextEnds() {
        var boundary = new ConversationWorker.TextBoundary();
        String first = "\u9009\u62e9\u8ba2\u5355\u3002";
        String second = "\u4fdd\u7559\u5ba2\u6237\uff01";
        assertThat(boundary.accept(first + "\u518d", false)).isEqualTo(first);
        assertThat(boundary.accept(second, false)).isEqualTo("\u518d" + second);
        assertThat(boundary.accept("\u5b8c\u6210\uff1f", false)).isEqualTo("\u5b8c\u6210\uff1f");
        assertThat(boundary.accept("", true)).isEmpty();
    }

    @Test void credentialsSplitAtAnyFlushNeverCrossThePersistenceBoundary() {
        for (String value : List.of("password=private", "sk-0123456789abcdef", "https://user:private@host",
                "https://user:private:other@host", "redis://:private@host/0",
                "https://user:private\u3002value@host", "redis://:\u79d8\uff01private@host/0",
                "Bearer private", "-----BEGIN PRIVATE KEY-----", "refresh_token=private", "client_secret=private",
                "\"refreshToken\": \"private\"", "client-secret = private", "cookie=private", "db_password=private",
                "API key = private", "Private key: private", "Set-Cookie: sessionid=private",
                "connection_string=Server=db;Pwd=private", "Connection string: private", "Pwd=private")) {
            for (int i = 1; i < value.length(); i++) {
                var boundary = new ConversationWorker.TextBoundary();
                int split = i;
                assertThatThrownBy(() -> {
                    String visible = boundary.accept(value.substring(0, split), false);
                    assertThat(visible).doesNotContain("user:", "private", "sk-", "\u79d8");
                    boundary.accept(value.substring(split), true);
                }).isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(ControlError.AI_PROVIDER_FAILED));
            }
        }
        var safe = new ConversationWorker.TextBoundary();
        assertThat(safe.accept("Select the cust", false)).isEqualTo("Select the ");
        assertThat(safe.accept("omer name and phone.", false)).isEqualTo("customer name and ");
        assertThat(safe.accept("", true)).isEqualTo("phone.");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"choices", "companionTables", "unresolvedTables", "diagnostics"})
    void damagedClarificationCannotBecomeFollowupContext(String field) {
        var db = mock(Read.class);
        var asked = new Question("One record per order", "digest", null, "1", Path.empty(), 1, null, List.of(), null, null);
        var run = new Run(new Basis("1", ""), "completed", 2, Set.of("source"), "input_required", null, 100);
        when(db.turn("c", "ask")).thenReturn(Optional.of(new Turn("ask", 1, "key", access.encode(asked))));
        when(db.attempt("c", "ask", "1")).thenReturn(Optional.of(new Attempt("ask", "1", 0, access.encode(run))));
        Map<String,Object> damaged = field.equals("diagnostics")
                ? Map.of("code", ControlError.AI_INVALID_PROPOSAL.code(), "params", Map.of(), "privateField", "private-payload")
                : Map.of("sourceId", "source", "table", "orders", "privateField", "private-payload");
        var feedback = Map.of("state", "needs-input", "reason", "ambiguous-table", field, List.of(damaged));
        when(db.parts("c", "ask", "1", 0, 2, 2049)).thenReturn(List.of(
                new Part("ask", "1", 1, access.encode(Map.of("type", "data-status", "data", feedback))),
                new Part("ask", "1", 2, access.encode(Map.of("type", "finish", "state", "completed")))));
        assertThatThrownBy(() -> ConversationClarification.read(access, db, "c", "ask", Set.of("source")::containsAll,
                new java.util.HashSet<>())).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsEntry("id", "ask/1/1").containsEntry("field", "data");
                    assertThat(failure.args().toString()).doesNotContain("private-payload", "privateField");
                });
    }

    @Test void clarificationRetainsOnlyStructuredReferencesAndCatalogDiagnosticFields() {
        var reference = new Reference("source", "sales.orders");
        var diagnostic = Map.<String,Object>of("code", ControlError.AI_INVALID_PROPOSAL.code(), "params", Map.of("path", "wizard.transforms"),
                "path", "wizard.transforms", "reasonId", "input-shape", "message", "The candidate is invalid.",
                "solution", "Review the selected fields.");
        var feedback = Map.of("state", "needs-input", "status", "needs-input", "originTurnId", "ask",
                "reason", "ambiguous-table", "choices", List.of(reference), "companionTables", List.of(reference),
                "unresolvedTables", List.of(reference), "diagnostics", List.of(diagnostic));
        var frame = Map.of("type", "data-status", "data", feedback);
        assertThat(access.json().readPart(new Part("ask", "1", 1, access.encode(frame))))
                .containsEntry("data", access.fields(access.encode(feedback)));
        assertThat(access.json().readPart(new Part("ask", "1", 2, access.encode(Map.of("type", "data-status", "data",
                Map.of("state", "needs-input", "reason", "select-tables", "originTurnId", "ask"))))))
                .containsEntry("type", "data-status");
    }

    @Test void longClarificationTextDoesNotBlockAnAuthorizedAnswerFromHistory() {
        var db = mock(Read.class);
        var asked = new Question("One record per order", "digest", null, "1", Path.empty(), 1, null, List.of(), null, null);
        var run = new Run(new Basis("1",""), "completed", 3, Set.of("source"), "input_required", null, 25000);
        when(db.turn("c", "ask")).thenReturn(Optional.of(new Turn("ask", 1, "key", access.encode(asked))));
        when(db.attempt("c", "ask", "1")).thenReturn(Optional.of(new Attempt("ask", "1", 0, access.encode(run))));
        var choice = new Reference("source", "orders");
        var feedback = Map.of("state", "needs-input", "reason", "ambiguous-table", "choices", List.of(choice));
        when(db.parts("c", "ask", "1", 0, 3, 2049)).thenReturn(List.of(
                new Part("ask", "1", 1, access.encode(Map.of("type", "text-delta", "delta", "word ".repeat(5000)))),
                new Part("ask", "1", 2, access.encode(Map.of("type", "data-status", "data", feedback))),
                new Part("ask", "1", 3, access.encode(Map.of("type", "finish", "state", "completed")))));
        var dependencies = new java.util.HashSet<String>();
        var reply = ConversationClarification.read(access, db, "c", "ask", Set.of("source")::containsAll, dependencies);
        assertThat(reply.scope(List.of(choice))).containsExactly(choice);
        assertThat(reply.context()).containsEntry("text", asked.text()).containsEntry("reason", "ambiguous-table");
        assertThat(reply.context()).doesNotContainKey("assistantQuestion");
        assertThat(dependencies).containsExactly("source");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void historyBoundsReadsAcrossFailedTurnsAndKeepsRecentCompletePairs(boolean edited) {
        var db = mock(Read.class);
        var worker = new ConversationWorker(access, new ConversationTurns.Accepted("c", "next", "1", "accepted", 1));
        var runs = new java.util.HashMap<Ref,Attempt>();
        var turns = new java.util.ArrayList<Turn>();
        for (int n = 512; n > 0; n--) {
            String id = "t" + n;
            String parent = edited && n == 512 ? "t400" : n == 1 ? null : "t" + (n - 1);
            var q = new Question("Question " + n, "digest", parent, "1", Path.empty(), n,
                    null, List.of(), null, null);
            turns.add(new Turn(id, n, "k" + n, access.encode(q)));
            var run = new Run(new Basis("1",""), n == 512 ? "completed" : "failed", 2, Set.of(), "answer", null, 30);
            runs.put(new Ref("c", id, "1"), new Attempt(id, "1", 0, access.encode(run)));
        }
        when(db.turns(eq("c"), anyLong(), anyInt())).thenAnswer(call -> {
            long before = call.getArgument(1);
            int count = call.getArgument(2);
            return turns.stream().filter(t -> t.seq() < before).limit(count).toList();
        });
        when(db.turn("c", "t400")).thenReturn(Optional.of(turns.get(512 - 400)));
        when(db.attempts(anyList())).thenReturn(runs);
        when(db.initialParts(anyList(), anyInt())).thenReturn(Map.of(new Ref("c", "t512", "1"), List.of(
                new Part("t512", "1", 1, access.encode(Map.of("type", "text-delta", "delta", "latest"))),
                new Part("t512", "1", 2, access.encode(Map.of("type", "finish", "state", "completed"))))));
        var next = new Question("next", "digest", "t512", "1", Path.empty(), 513, null, List.of(), null, null);
        assertThat(worker.history(db, next, 513, access.visibility())).containsExactly(List.of(
                Map.of("role", "user", "content", "Question 512"), Map.of("role", "assistant", "content", "latest")));
        verify(db, times(edited ? 1 : 0)).turn(anyString(), anyString());
        verify(db, atMost(edited ? 3 : 4)).turns(eq("c"), anyLong(), anyInt());
        verify(db, atMost(4)).attempts(anyList());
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
                            ? Map.of("type","data-proposal","proposalId","p","data",Map.of("candidateWizard",Map.of("title","private payload"))) : Map.of("type","finish","state","completed")))));
        }
        when(db.turns("c", 69, 64)).thenReturn(turns.subList(0,64));
        when(db.turns("c", 5, 64)).thenReturn(turns.subList(64,68));
        when(db.attempts(anyList())).thenReturn(runs);
        when(db.initialParts(anyList(),
                anyInt())).thenReturn(frames);
        var current = new Question("next", "digest", "t68", "1", Path.empty(), 69, null, List.of(), null, null);
        var groups = worker.history(db, current, 69, access.visibility());
        assertThat(groups).hasSize(66);
        assertThat(groups.getFirst().getFirst()).containsEntry("content", "Question 1");
        assertThat(groups.get(1).getFirst()).containsEntry("content", "Question 4");
        assertThat(groups.get(1).getLast()).containsExactlyInAnyOrderEntriesOf(Map.of("role","assistant","content","reply 4"));
        assertThat(groups.getLast().getLast()).containsEntry("content", "reply 68");
    }

    @Test void snapshotsFreezeHighWaterRejectGapsAndHideNewlyRestrictedDependencies() {
        var db = mock(Read.class);
        var store = mock(AiConversationStore.class);
        var assistant = mock(ConversationAssistant.class, CALLS_REAL_METHODS);
        var scoped = new ConversationAccess(store, access.scope(), "author", null, assistant, new ConversationJson(json), Locale.ENGLISH, () -> {});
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
        when(assistant.sourceSnapshot()).thenAnswer(call -> ConversationStoreFixture.visibility(ignored -> true));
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
        assertThatThrownBy(() -> history.snapshot("c","t","1",null,"t.1.63"))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(error.args()).containsEntry("field", "seq");
                });
        assertThatThrownBy(() -> history.snapshot("c","t","1",null,"t.1.67"))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(ControlError.AI_CONVERSATION_CHANGED));
        assertThatThrownBy(() -> history.snapshot("c","t","1",null,"t.2.63"))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
        assertThat(history.detail("c").toString()).contains("Order details");
        when(assistant.sourceSnapshot()).thenAnswer(call -> ConversationStoreFixture.visibility(ignored -> false));
        assertThat(history.detail("c").toString()).contains("Tapstate AI").doesNotContain("Order details", "generation");
        assertThatThrownBy(() -> history.snapshot("c","t","1",null,null)).isInstanceOf(TapstateException.class);
        verify(store, never()).write(any(), any(), any());
        verify(store, never()).create(any(), any(), any());
    }

    @Test void retainedSourceCannotReleaseHistoryAfterItsCustomerTableIsRemoved() {
        var db = mock(Read.class);
        var store = mock(AiConversationStore.class);
        var assistant = mock(ConversationAssistant.class, CALLS_REAL_METHODS);
        var scoped = new ConversationAccess(store, access.scope(), "author", null, assistant,
                new ConversationJson(json), Locale.ENGLISH, () -> {});
        when(store.read(eq(access.scope()), any())).thenAnswer(call -> {
            java.util.function.Function<Read,?> read = call.getArgument(1);
            return read.apply(db);
        });
        var now = java.time.Instant.EPOCH;
        when(db.epoch()).thenReturn("epoch");
        when(db.draft()).thenReturn(new PipelineDraftSummary("orders-sync", PipelineDraft.Mode.WIZARD, "Orders",
                "", 1L, null, null, null, now, now, "author"));
        var dependencies = ConversationDependencies.capture(Set.of("sales"), Map.of("sales", Set.of("customers")));
        var full = new io.tapstate.core.model.SourceResource("sales", null, "mongodb", Map.of(), null,
                List.of(io.tapstate.core.model.TableRef.literal("orders"), io.tapstate.core.model.TableRef.literal("customers")), null, null);
        var narrowed = new io.tapstate.core.model.SourceResource("sales", null, "mongodb", Map.of(), null,
                List.of(io.tapstate.core.model.TableRef.literal("orders")), null, null);
        when(assistant.sourceSnapshot()).thenReturn(ConversationDependencies.visibility(Map.of("sales", narrowed)));
        var path = Path.empty().advance("t", "main", null);
        var head = Head.empty(null, "first").progress(1, path,
                new Generation("t", "1", "completed"), dependencies, 0).nameIntent("Customer model");
        when(db.header("c")).thenReturn(Optional.of(new Header("c", "key", 2, 100L, scoped.encode(head))));
        var question = new Question("Customer details", "digest", null, "1", path, 2, null, List.of(), null, null);
        var turn = new Turn("t", 1, "key", scoped.encode(question));
        var run = new Run(new Basis("1", ""), "completed", 1, dependencies, "answer", null, 30);
        var attempt = new Attempt("t", "1", 0, scoped.encode(run));
        when(db.turns("c", 2, 10)).thenReturn(List.of(turn));
        when(db.turn("c", "t")).thenReturn(Optional.of(turn));
        when(db.attempt("c", "t", "1")).thenReturn(Optional.of(attempt));
        when(db.attempts(anyList())).thenReturn(Map.of(new Ref("c", "t", "1"), attempt));
        assertThat(ConversationWorker.eligible(run, question, dependencies,
                ConversationDependencies.visibility(Map.of("sales", full)))).isTrue();
        assertThat(ConversationWorker.eligible(run, question, dependencies, assistant.sourceSnapshot())).isFalse();
        var history = new ConversationHistory(scoped);
        assertThat(history.detail("c").toString()).doesNotContain("Customer model", "generation");
        assertThat(history.messages("c", null, null, 10).toString())
                .contains("unavailable").doesNotContain("Customer details");
        assertThatThrownBy(() -> history.snapshot("c", "t", "1", null, null))
                .isInstanceOfSatisfying(TapstateException.class,
                        ex -> assertThat(ex.code()).isEqualTo(missing().code()));
        verify(db, never()).initialParts(argThat(refs -> !refs.isEmpty()), anyInt());
        verify(db, never()).parts(anyString(), anyString(), anyString(), anyLong(), anyLong(), anyInt());
    }

    @Test void submissionRejectsExcessOrUnboundedReferencesAndOldClientsNeedNone() {
        String raw = "{\"text\":\"Model\",\"clientTurnId\":\"key\",\"revision\":1,\"expectedVersion\":1}";
        assertThat(json.readValue(raw, ConversationTurns.Submit.class).references()).isEmpty();
        var refs = List.of(new Reference("db", "orders"));
        assertThatThrownBy(() -> new ConversationTurns.Submit("key",1,"main","pipeline-assist",1,"tag",
                "a".repeat(23999),null,null,null,null,null,refs)).isInstanceOf(TapstateException.class);
    }
}
