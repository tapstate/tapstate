package io.tapstate.e2e;

import io.tapstate.control.restapi.BuilderFixtureWizard;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.testsupport.DockerGate;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Two independent author sessions, a real HTTP model transport and the actual conditional draft API. */
class BuilderConversationIT {
    private static final String ROOT = "/api/pipelines/" + BuilderIntegrationFixture.PIPELINE;
    private static final String COLLECTION = ROOT + "/ai/conversations";

    @BeforeAll static void prerequisites() {
        DockerGate.require();
        RealConnectorGate.require("mysql", "mongodb");
    }

    @Test void lostResponsesAndConcurrentChangesDoNotReplayProvidersOrWrites() throws Exception {
        try (var fixture = new BuilderIntegrationFixture(true); var http = HttpClient.newHttpClient()) {
            var author = fixture.control();
            var device = new ControlPlane(fixture.server().baseUrl());
            device.login("e2e", "e2e-password");
            verifyCreateReplayAfterReplacement(author, device);
            var create = creation(draftTag(author));
            var first = post(author, COLLECTION, create, 201);
            String path = COLLECTION + "/" + first.get("id");
            assertThat(post(device, COLLECTION, create, 201).get("id")).isEqualTo(first.get("id"));
            var measurements = fixture.server().builderMeasurements();
            measurements.verifyRead(device.sourceRequest("GET", COLLECTION, null, null, 200),
                    "pipeline_bindings", "conversations");
            var sibling = post(author, COLLECTION, Map.of("createKey", System.currentTimeMillis() + ":" + UUID.randomUUID(),
                    "draftETag", first.get("draftETag"), "title", "Second conversation"), 201);
            device.sourceRequest("GET", path.replace(BuilderIntegrationFixture.PIPELINE, "builder_existing"), null, null, 404);
            int beforeInvalid = fixture.provider().calls();
            for (String mixed : List.of("refresh_token=private-sample", "client_secret: private-sample",
                    "redis://:private-sample@host/0",
                    "Use {\"name\":\"private-sample\"}", "[{\"id\":42}]", "Use numbers [10086, 20000]",
                    "{\"customer\":{\"https://user:private-sample\\u0040host\":1}}")) {
                var unsafe = submit(first, mixed);
                for (var explicit : List.of(false, true)) {
                    if (explicit) unsafe.put("inputFormat", "text");
                    else unsafe.remove("inputFormat");
                    author.sourceRequest("POST", path + "/turns", unsafe, null, 400);
                }
            }
            assertThat(get(device, path)).containsEntry("version", first.get("version"));
            assertThat(fixture.provider().calls()).isEqualTo(beforeInvalid);
            assertThat(fixture.provider().requests()).noneMatch(r -> r.contains("private-sample"));
            verifyConversationLimits(fixture, device, first, path);
            var input = submit(first, "Build an order document with customer and line items.");
            fixture.provider().reset();
            fixture.provider().holdNext();
            var accepted = post(author, path + "/turns", input, 202);
            try {
                assertThat(fixture.provider().awaitEntered(Duration.ofSeconds(12))).isTrue();
                assertThat(post(device, path + "/turns", input, 202)).isEqualTo(accepted);
                var live = get(device, path);
                device.sourceRequest("POST", path + "/turns", submit(live, "A competing edit."), null, 409);
                device.sourceRequest("PATCH", path, Map.of("title", "My order model"), tag(live), 200);
                assertThat(get(device, COLLECTION + "/" + sibling.get("id")).get("version")).isEqualTo(1L);
            } finally {
                fixture.provider().release();
            }
            String attempt = attempt(path, accepted);
            var reader = new EventReader(http, fixture.server().baseUrl());
            var stream = reader.read(device, attempt);
            assertThat(stream).contains("data-proposal", "finish").doesNotContain("reasoning");
            var snapshot = get(author, attempt);
            assertThat(snapshot.get("state")).isEqualTo("completed");
            var progress = ((List<?>) snapshot.get("parts")).stream().map(BuilderConversationIT::object)
                    .filter(part -> "data-progress".equals(part.get("type"))).map(part -> object(part.get("data")))
                    .map(data -> data.get("stage") + "/" + data.get("state")).toList();
            assertThat(progress).containsExactly("sources/started", "sources/completed", "design/started",
                    "design/completed", "validation/started", "validation/completed");
            var resume = http.send(HttpRequest.newBuilder(fixture.server().baseUrl().resolve(attempt + "/events"))
                    .timeout(Duration.ofSeconds(10)).header("Authorization", "Bearer " + device.credential())
                    .header("Last-Event-ID", (String)snapshot.get("resumeAfter")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(resume.statusCode()).isEqualTo(200);
            assertThat(resume.body()).isEmpty();
            assertThat(fixture.provider().calls()).isOne();
            var head = get(author, path);
            assertThat(head).containsEntry("title", "My order model").containsEntry("titleSource", "manual");
            var body = draft(fixture, snapshot);
            // Same Source id, connector and table selectors, but discovery still describes the original database.
            fixture.pointOrdersAt("information_schema");
            var reviewPath = path + "/proposals/" + object(head.get("proposal")).get("id") + ":review";
            var rejected = author.sourceRequest("POST", reviewPath, Map.of("draft", body,
                    "draftETag", head.get("draftETag"), "expectedVersion", head.get("version")), null, 412);
            assertThat(rejected.body()).contains("TS0210045").doesNotContain("reviewToken");
            assertThat(author.pipelineDraft(BuilderIntegrationFixture.PIPELINE)).hasValue(fixture.original());
            fixture.pointOrdersAt("builder_fixture");
            var proof = review(author, path, head, body);
            var changed = new LinkedHashMap<>(body);
            changed.put("name", "unreviewed");
            assertThat(save(http, fixture, proof, changed, key()).statusCode()).isEqualTo(412);
            assertThat(author.pipelineDraft(BuilderIntegrationFixture.PIPELINE)).hasValue(fixture.original());
            // A newly created Source is a distinct input even with an identical definition.
            author.deleteSource("orders_src");
            fixture.pointOrdersAt("builder_fixture");
            fixture.rediscoverOrders();
            var obsolete = key();
            assertThat(save(http, fixture, proof, body, obsolete).statusCode()).isEqualTo(412);
            device.sourceRequest("GET", path + "/actions/" + obsolete, null, null, 404);
            assertThat(author.pipelineDraft(BuilderIntegrationFixture.PIPELINE)).hasValue(fixture.original());
            var decision = submit(head, null);
            decision.put("decision", Map.of("type","confirm","sourceTurnId",accepted.get("turnId"),
                    "attemptId",accepted.get("attemptId")));
            var local = post(device, path + "/turns", decision, 200);
            assertThat(post(author, path + "/turns", decision, 200)).isEqualTo(local);
            var stale = get(author, path);
            assertThat(object(stale.get("proposal"))).containsEntry("status","stale");
            assertThat(stale.get("draftRevision")).isEqualTo(head.get("draftRevision"));
            assertThat(save(http, fixture, proof, body, key()).statusCode()).isEqualTo(412);
            assertThat(fixture.provider().calls()).isOne();
            var next = post(device, path + "/turns", submit(stale, "Keep only customer name and phone."), 202);
            var second = attempt(path, next);
            reader.read(device, second);
            var adjustedSnapshot = get(device, second);
            var proposal = ((List<?>)adjustedSnapshot.get("parts")).stream().map(BuilderConversationIT::object)
                    .filter(part -> "data-proposal".equals(part.get("type"))).findFirst().orElseThrow();
            var fieldEvidence = (List<?>) object(proposal.get("data")).get("outputFields");
            var customer = fieldEvidence.stream().map(BuilderConversationIT::object)
                    .filter(row -> "customer".equals(row.get("path"))).findFirst().orElseThrow();
            assertThat(customer).containsEntry("after", List.of("name", "phone"));
            var mutation = draft(fixture, adjustedSnapshot);
            var current = get(device, path);
            var reviewed = review(device, path, current, mutation);
            // A selector outside the reviewed model cannot change its connection or used tables.
            for (int refinement = 0; refinement < 2; refinement++) {
                if (refinement == 1) {
                    var denied = submit(get(device, path), "Use orders again.");
                    denied.put("references", List.of(Map.of("sourceId", "orders_src", "table", "orders")));
                    fixture.selectOrdersTables("customers", "order_items");
                    post(device, path + "/turns", denied, 404);
                }
                fixture.selectOrdersTables("orders", "customers", "order_items", "audit_log_" + refinement);
                if (refinement == 0) fixture.rediscoverOrders();
                var refinementInput = submit(get(device, path), "Keep the same customer name and phone.");
                if (refinement == 1) refinementInput.put("references", List.of(Map.of("sourceId", "orders_src", "table", "orders")));
                var refined = post(device, path + "/turns", refinementInput, 202);
                String refinedAttempt = attempt(path, refined);
                reader.read(device, refinedAttempt);
                var refinedSnapshot = get(device, refinedAttempt);
                assertThat(refinedSnapshot.toString()).contains("data-proposal").doesNotContain("TS0210045");
                mutation = draft(fixture, refinedSnapshot);
                reviewed = review(device, path, get(device, path), mutation);
            }
            var finalReviewed = reviewed;
            var finalMutation = mutation;
            String action = key();
            try (var writers = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
                var barrier = new java.util.concurrent.CyclicBarrier(2);
                java.util.concurrent.Callable<HttpResponse<String>> write = () -> {
                    barrier.await(10, java.util.concurrent.TimeUnit.SECONDS);
                    return save(http, fixture, finalReviewed, finalMutation, action);
                };
                var one = writers.submit(write);
                var two = writers.submit(write);
                for (var result : List.of(one.get(), two.get())) {
                    assertThat(result.statusCode()).isEqualTo(200);
                    assertThat(object(JsonReader.parse(result.body()))).containsEntry("revision", 2L);
                }
            }
            fixture.pointOrdersAt("builder_fixture");
            // Later conversations start without the proposal's discovery binding.
            fixture.rediscoverOrders();
            assertThat(save(http, fixture, reviewed, changed, action).statusCode()).isEqualTo(409);
            var receipt = get(author, path + "/actions/" + action);
            assertThat(receipt).containsEntry("status","applied").containsEntry("revision",2L);
            assertThat(get(author, ROOT + "/draft")).containsEntry("revision", 2L);
            author.sourceRequest("PUT", ROOT + "/draft", mutation, (String)receipt.get("draftETag"), 200);
            assertThat(get(device, path + "/actions/" + action)).isEqualTo(receipt);
            var replay = save(http, fixture, reviewed, mutation, action);
            assertThat(replay.statusCode()).isEqualTo(200);
            assertThat(object(JsonReader.parse(replay.body()))).containsAllEntriesOf(receipt);
            assertThat(get(device, ROOT + "/draft")).containsEntry("revision",3L);
            assertThat(fixture.provider().calls()).isEqualTo(4);
            var delete = get(author, path);
            author.sourceRequest("DELETE", path, null, tag(delete), 204);
            device.sourceRequest("GET", path, null, null, 404);
            device.sourceRequest("GET", attempt, null, null, 404);
            String other = COLLECTION + "/" + sibling.get("id");
            assertThat(get(device, other)).containsEntry("title","Second conversation");
            retryAndStop(fixture, device, other, reader);
            verifyWindowAndReplay(fixture, device);
            verifyRejectionRace(fixture, device, http);
            verifyContestedDeletionAndPageBudget(fixture, device);
            verifyRefinementBeforeApplicationAndAmbiguity(fixture, device, reader);
            var inputs = fixture.addUndiscoveredInputTables();
            var budget = post(author, COLLECTION, creation(draftTag(author)), 201);
            String budgetPath = COLLECTION + "/" + budget.get("id");
            var beforeBudget = get(device, budgetPath);
            var oversized = submit(beforeBudget, "Add these inputs.");
            oversized.put("references", inputs.stream().map(table ->
                    Map.of("sourceId", "undiscovered", "table", table)).toList());
            int callsBeforeBudget = fixture.provider().calls();
            assertThat(author.sourceRequest("POST", budgetPath + "/turns", oversized, null, 422).body())
                    .contains("TS0210042");
            assertThat(get(device, budgetPath)).isEqualTo(beforeBudget);
            assertThat(fixture.provider().calls()).isEqualTo(callsBeforeBudget);
        }
    }

    // Streams close after a bounded delivery window, including while validation is still running.
    private record EventReader(HttpClient http, java.net.URI base) {
        String read(ControlPlane api, String attempt) throws Exception {
            var stream = new StringBuilder();
            String after = null;
            for (int window = 0; window < 3; window++) {
                var request = HttpRequest.newBuilder(base.resolve(attempt + "/events"))
                        .timeout(Duration.ofSeconds(30)).header("Authorization", "Bearer " + api.credential());
                if (after != null) request.header("Last-Event-ID", after);
                var reply = http.send(request.GET().build(), HttpResponse.BodyHandlers.ofString());
                assertThat(reply.statusCode()).isEqualTo(200);
                boolean finished = false;
                for (var line : reply.body().lines().toList()) {
                    if (line.startsWith("id: ")) after = line.substring(4);
                    if (line.startsWith("data: ") && "finish".equals(object(JsonReader.parse(line.substring(6))).get("type")))
                        finished = true;
                }
                stream.append(reply.body());
                if (finished) return stream.toString();
            }
            throw new AssertionError("Attempt did not finish within three delivery windows");
        }
    }

    private static void verifyCreateReplayAfterReplacement(ControlPlane author, ControlPlane device) {
        String id = "builder_recreated";
        String root = "/api/pipelines/" + id;
        String collection = root + "/ai/conversations";
        var draft = BuilderIntegrationFixture.blankDraft(id, "replaced_output");
        author.createPipelineDraft(id, draft);
        var request = Map.of("createKey", System.currentTimeMillis() + ":" + key(),
                "draftETag", "\"1\"", "title", "Original only");
        var created = post(author, collection, request, 201);
        String tag = (String) created.get("draftETag");
        author.sourceRequest("PUT", root + "/draft", draft, tag, 200);
        var replayed = post(device, collection, request, 201);
        assertThat(replayed).containsEntry("id", created.get("id")).containsEntry("draftRevision", 2L);
        author.sourceRequest("DELETE", root + "/draft", null, (String) replayed.get("draftETag"), 204);
        author.createPipelineDraft(id, draft);
        assertThat(device.sourceRequest("POST", collection, request, null, 412).body()).contains("TS0210045");
        assertThat((List<?>) get(device, collection).get("items")).isEmpty();
    }

    private static void verifyRefinementBeforeApplicationAndAmbiguity(BuilderIntegrationFixture fixture,
            ControlPlane device, EventReader reader) throws Exception {
        var author = fixture.control();
        var provider = fixture.provider();
        String pipeline = "builder_unapplied";
        String root = "/api/pipelines/" + pipeline;
        String collection = root + "/ai/conversations";
        var original = author.createPipelineDraft(pipeline, BuilderIntegrationFixture.blankDraft(pipeline, "unsaved_output"));
        var head = post(author, collection, creation("\"1\""), 201);
        String path = collection + "/" + head.get("id");
        provider.reset();
        var first = post(author, path + "/turns", submit(head, "Build an order with customer and line items."), 202);
        assertThat(reader.read(device, attempt(path, first)))
                .contains("data-proposal");
        var next = post(device, path + "/turns", submit(get(device, path), "Keep only customer name and phone."), 202);
        String second = attempt(path, next);
        assertThat(reader.read(author, second)).contains("data-proposal");
        var proposal = ((List<?>)get(author, second).get("parts")).stream().map(BuilderConversationIT::object)
                .filter(part -> "data-proposal".equals(part.get("type"))).findFirst().orElseThrow();
        var changes = (List<?>)object(proposal.get("data")).get("outputFields");
        var customer = changes.stream().map(BuilderConversationIT::object)
                .filter(row -> "customer".equals(row.get("path"))).findFirst().orElseThrow();
        assertThat(customer).containsEntry("after", List.of("name", "phone"));
        assertThat(((List<?>)customer.get("before")).stream().map(Object::toString).toList()).contains("name", "phone", "city", "level");
        assertThat(provider.requests().getLast()).contains("workingWizard");
        assertThat(author.pipelineDraft(pipeline)).hasValue(original);

        provider.invalidJoinNext();
        var invalidJoin = post(device, path + "/turns", submit(get(device, path), "Check the customer join."), 202);
        String deniedJoin = attempt(path, invalidJoin);
        assertThat(reader.read(author, deniedJoin))
                .contains("needs-input", io.tapstate.control.core.ControlError.AI_INVALID_PROPOSAL.code())
                .doesNotContain("data-proposal");
        var stored = get(device, deniedJoin);
        assertThat(stored.get("parts").toString()).contains("needs-input",
                io.tapstate.control.core.ControlError.AI_INVALID_PROPOSAL.code()).doesNotContain("data-proposal");
        assertThat(author.pipelineDraft(pipeline)).hasValue(original);
        var deletion = post(author, collection, creation("\"1\""), 201);
        String removal = collection + "/" + deletion.get("id");
        provider.deleteFieldNext();
        var drop = post(author, removal + "/turns", submit(deletion, "Remove the refresh_token field."), 202);
        assertThat(reader.read(device, attempt(removal, drop)))
                .contains("data-proposal", "refresh_token", "completed").doesNotContain("failed");
        assertThat(author.pipelineDraft(pipeline)).hasValue(original);
        fixture.addSecondCustomerSource();
        var additional = submit(get(device, path), "Check the other customer source before applying.");
        additional.put("references", List.of(Map.of("sourceId", "alternate", "table", "customers")));
        provider.answerNext("Both sources are available.");
        var added = post(device, path + "/turns", additional, 202);
        assertThat(reader.read(author, attempt(path, added)))
                .contains("completed").doesNotContain("failed");
        var deltas = ((List<?>) get(device, attempt(path, added)).get("parts")).stream()
                .map(BuilderConversationIT::object).filter(frame -> "text-delta".equals(frame.get("type")))
                .map(frame -> (String) frame.get("delta")).collect(java.util.stream.Collectors.joining());
        assertThat(deltas).isEqualTo("Both sources are available.");
        assertThat(provider.requests().getLast()).contains("workingWizard", "alternate", "orders_src");
        assertThat(author.pipelineDraft(pipeline)).hasValue(original);
        provider.reset();
        var blank = post(author, collection, creation("\"1\""), 201);
        String other = collection + "/" + blank.get("id");
        var asked = post(author, other + "/turns", submit(blank, "Build an order with customer and line items."), 202);
        var events = reader.read(device, attempt(other, asked));
        assertThat(events).contains("ambiguous-table", "alternate", "orders_src").doesNotContain("data-proposal");
        var pending = get(device, other);
        assertThat(pending).containsEntry("nextAction", "provide_input");
        var pickOrder = submit(pending, "@orders_src.orders");
        pickOrder.put("replyToTurnId", asked.get("turnId"));
        pickOrder.put("references", List.of(Map.of("sourceId", "orders_src", "table", "orders")));
        var orderAnswer = post(device, other + "/turns", pickOrder, 202);
        String customerQuestion = reader.read(author, attempt(other, orderAnswer));
        assertThat(customerQuestion).contains("ambiguous-table", "alternate", "customers").doesNotContain("data-proposal");
        assertThat(provider.requests().getLast()).contains("assistantQuestion", "One document per order",
                "Build an order with customer and line items.", "@orders_src.orders");
        provider.answerNext("Please choose a source.");
        var help = submit(get(author, other), "Why do I need to pick one?");
        help.put("replyToTurnId", orderAnswer.get("turnId"));
        var explanation = post(author, other + "/turns", help, 202);
        reader.read(device, attempt(other, explanation));
        var stillOpen = get(device, other);
        assertThat(stillOpen).containsEntry("nextAction", "provide_input")
                .containsEntry("clarificationTurnId", orderAnswer.get("turnId"));
        var choice = submit(stillOpen, "Use this customer table.");
        choice.put("replyToTurnId", orderAnswer.get("turnId"));
        choice.put("references", List.of(Map.of("sourceId", "orders_src", "table", "customers")));
        provider.holdNext();
        try {
            var held = post(device, other + "/turns", choice, 202);
            assertThat(provider.awaitEntered(Duration.ofSeconds(12))).isTrue();
            post(author, other + "/turns/" + held.get("turnId") + ":stop", Map.of("actionKey", key(),
                    "expectedVersion", get(device, other).get("version"), "expectedAttempt", held.get("attemptId")), 200);
            assertThat(get(author, other)).containsEntry("nextAction", "provide_input")
                    .containsEntry("clarificationTurnId", orderAnswer.get("turnId"));
        } finally {
            provider.release();
        }
        var plain = submit(get(author, other), "Please show the matching sources again.");
        plain.put("replyToTurnId", orderAnswer.get("turnId"));
        var repeated = post(author, other + "/turns", plain, 202);
        assertThat(reader.read(device, attempt(other, repeated)))
                .contains("ambiguous-table", "customers").doesNotContain("data-proposal");
        var selection = submit(get(device, other), "Use the selected customer table.");
        selection.put("replyToTurnId", repeated.get("turnId"));
        selection.put("references", List.of(Map.of("sourceId", "orders_src", "table", "customers")));
        var forged = new LinkedHashMap<>(selection);
        forged.put("text", "@orders_src.orders");
        forged.put("references", List.of(Map.of("sourceId", "orders_src", "table", "orders")));
        author.sourceRequest("POST", other + "/turns", forged, null, 412);
        forged.remove("replyToTurnId");
        author.sourceRequest("POST", other + "/turns", forged, null, 412);
        var beforeForgery = get(device, other);
        forged.put("decision", Map.of("type", "confirm", "sourceTurnId", asked.get("turnId"),
                "attemptId", asked.get("attemptId")));
        author.sourceRequest("POST", other + "/turns", forged, null, 412);
        assertThat(get(device, other)).isEqualTo(beforeForgery);
        assertThat(provider.calls()).isEqualTo(5);
        provider.unknownTableNext();
        var accepted = post(device, other + "/turns", selection, 202);
        assertThat(post(author, other + "/turns", selection, 202)).isEqualTo(accepted);
        var reply = reader.read(author, attempt(other, accepted));
        assertThat(reply).contains("needs-input", "diagnostics").doesNotContain("data-proposal");
        assertThat(provider.requests().getLast()).contains("necessaryClarification", "choices", "alternate",
                "assistantQuestion", "Keep only customer name and phone.", "Use the selected customer table.",
                "Build an order with customer and line items.");
        var repair = post(device, other + "/turns", submit(get(device, other), "Correct the table name."), 202);
        assertThat(reader.read(author, attempt(other, repair)))
                .contains("data-proposal").doesNotContain("ambiguous-table");
        assertThat(provider.requests().getLast()).contains("Build an order with customer and line items.",
                "Use the selected customer table.", "Correct the table name.", "orders_src", "references");
        selection.put("clientTurnId", key());
        selection.put("expectedVersion", get(device, other).get("version"));
        device.sourceRequest("POST", other + "/turns", selection, null, 412);
        assertThat(provider.calls()).isEqualTo(7);
        var refinement = post(device, other + "/turns", submit(get(device, other), "Keep both line items."), 202);
        var refined = reader.read(author, attempt(other, refinement));
        assertThat(refined).contains("data-proposal").doesNotContain("ambiguous-table");
        assertThat(provider.requests().getLast()).contains("Correct the table name.", "workingWizard");
        assertThat(provider.calls()).isEqualTo(8);

        var confirm = submit(get(device, other), null);
        confirm.put("decision", Map.of("type", "confirm", "sourceTurnId", accepted.get("turnId"),
                "attemptId", accepted.get("attemptId")));
        post(device, other + "/turns", confirm, 200);
        provider.answerNext("The selected customer table is retained.");
        var retained = post(author, other + "/turns", submit(get(device, other), "Which customer table did I confirm?"), 202);
        assertThat(reader.read(device, attempt(other, retained)))
                .contains("completed").doesNotContain("failed");
        assertThat(provider.requests().getLast()).contains("effectiveRequirements", "Use the selected customer table.",
                "\\\"references\\\":", "orders_src", "customers").doesNotContain("alternate", "\\\"workingWizard\\\":");

        var eventHead = post(author, collection, creation("\"1\""), 201);
        String eventPath = collection + "/" + eventHead.get("id");
        provider.appendEventsNext();
        var append = submit(eventHead, "Append each event to the destination as it arrives.");
        append.put("references", List.of(Map.of("sourceId", "alternate", "table", "events")));
        var submitted = post(author, eventPath + "/turns", append, 202);
        String eventAttempt = attempt(eventPath, submitted);
        assertThat(reader.read(device, eventAttempt))
                .contains("data-proposal");
        var part = ((List<?>) get(device, eventAttempt).get("parts")).stream().map(BuilderConversationIT::object)
                .filter(row -> "data-proposal".equals(row.get("type"))).findFirst().orElseThrow();
        var view = object(object(part.get("data")).get("candidateWizard"));
        assertThat(view).containsEntry("destinationWriteMode", "append");
        assertThat(object(view.get("root"))).containsEntry("keys", List.of());
        review(device, eventPath, get(device, eventPath), BuilderFixtureWizard.candidate(original, view));
        assertThat(author.pipelineDraft(pipeline)).hasValue(original);

        var joinHead = post(author, collection, creation("\"1\""), 201);
        String joinPath = collection + "/" + joinHead.get("id");
        var initial = submit(joinHead, "Build an order with customer and line items.");
        initial.put("references", List.of(Map.of("sourceId", "orders_src", "table", "orders"),
                Map.of("sourceId", "orders_src", "table", "order_items")));
        provider.unknownTableNext();
        int beforeRepair = provider.calls();
        var invalid = post(author, joinPath + "/turns", initial, 202);
        assertThat(reader.read(device, attempt(joinPath, invalid)))
                .contains("needs-input", "diagnostics").doesNotContain("data-proposal");
        assertThat(post(device, joinPath + "/turns", initial, 202)).isEqualTo(invalid);
        assertThat(provider.calls()).isEqualTo(beforeRepair + 1);
        var correction = submit(get(device, joinPath), "Add customers to these inputs.");
        correction.put("references", List.of(Map.of("sourceId", "orders_src", "table", "customers")));
        var corrected = post(device, joinPath + "/turns", correction, 202);
        assertThat(reader.read(author, attempt(joinPath, corrected)))
                .contains("data-proposal").doesNotContain("ambiguous-table");
        assertThat(provider.requests().getLast()).contains("orders_src", "order_items", "customers");
        assertThat(provider.calls()).isEqualTo(beforeRepair + 2);

        // Invalid model output must not resolve either of the remaining customer alternatives.
        var retryHead = post(author, collection, creation("\"1\""), 201);
        String retryPath = collection + "/" + retryHead.get("id");
        var query = post(author, retryPath + "/turns",
                submit(retryHead, "Build an order with customer and line items."), 202);
        assertThat(reader.read(device, attempt(retryPath, query))).contains("ambiguous-table", "orders");
        var orderPick = submit(get(device, retryPath), "Use orders from orders_src.");
        orderPick.put("references", List.of(Map.of("sourceId", "orders_src", "table", "orders")));
        provider.unknownTableNext();
        var badModel = post(device, retryPath + "/turns", orderPick, 202);
        assertThat(reader.read(author, attempt(retryPath, badModel)))
                .contains("needs-input", "diagnostics").doesNotContain("data-proposal");
        var retry = post(author, retryPath + "/turns", submit(get(author, retryPath), "Correct the table name."), 202);
        assertThat(reader.read(device, attempt(retryPath, retry)))
                .contains("ambiguous-table", "customers", "orders_src", "alternate").doesNotContain("data-proposal");
        var customerPick = submit(get(device, retryPath), "Use customers from orders_src.");
        customerPick.put("references", List.of(Map.of("sourceId", "orders_src", "table", "customers")));
        var resolved = post(device, retryPath + "/turns", customerPick, 202);
        assertThat(reader.read(author, attempt(retryPath, resolved))).contains("data-proposal");

        fixture.addOtherInputs();
        var fresh = post(author, collection, creation("\"1\""), 201);
        String many = collection + "/" + fresh.get("id");
        int prior = provider.calls();
        for (String text : List.of("One shipment per customer.", "Which table should I select?")) {
            var waiting = post(author, many + "/turns", submit(get(author, many), text), 202);
            assertThat(reader.read(device, attempt(many, waiting)))
                    .contains("select-tables").doesNotContain("data-proposal");
        }
        assertThat(provider.calls()).isEqualTo(prior);
        var selected = submit(get(device, many), "Use this customer table.");
        selected.put("references", List.of(Map.of("sourceId", "orders_src", "table", "customers")));
        provider.answerNext("I will use this customer table.");
        var ready = post(device, many + "/turns", selected, 202);
        assertThat(reader.read(author, attempt(many, ready)))
                .contains("completed").doesNotContain("failed");
        assertThat(provider.requests().getLast()).contains("One shipment per customer.", "Which table should I select?",
                "Use this customer table.", "originalRequest");
        assertThat(get(author, many)).containsEntry("nextAction", "none").doesNotContainKey("clarificationTurnId");
        provider.answerNext("Each shipment belongs to the selected customer.");
        var continuation = post(author, many + "/turns", submit(get(device, many), "Explain the output grain."), 202);
        assertThat(reader.read(device, attempt(many, continuation))).contains("completed").doesNotContain("select-tables");
        assertThat(provider.requests().getLast()).contains("Explain the output grain.", "orders_src", "customers")
                .doesNotContain("alternate");
        assertThat(provider.calls()).isEqualTo(prior + 2);
        assertThat(author.pipelineDraft(pipeline)).hasValue(original);
    }

    private static void verifyConversationLimits(BuilderIntegrationFixture fixture, ControlPlane device,
                                                 Map<String,Object> first, String path) {
        var before = get(device, path);
        var provider = fixture.provider();
        int calls = provider.calls();
        String id = (String) first.get("id");
        var input = submit(first, "Describe the order model.");
        fixture.withUsage(id, "active", 4, () -> {
            var refusal = device.sourceRequest("POST", path + "/turns", input, null, 429);
            assertThat(refusal.body()).contains("TS0480074", "reply").doesNotContain("TS0210031");
            assertThat(get(device, path)).isEqualTo(before);
        });
        fixture.withUsage(id, "bytes", 256L << 20, () -> {
            var refusal = device.sourceRequest("POST", path + "/turns", input, null, 409);
            assertThat(refusal.body()).contains("TS0480075", "history").doesNotContain("TS0210031");
            assertThat(get(device, path)).isEqualTo(before);
        });
        assertThat(provider.calls()).isEqualTo(calls);
    }

    private static void verifyContestedDeletionAndPageBudget(BuilderIntegrationFixture fixture, ControlPlane device)
            throws Exception {
        var author = fixture.control();
        var provider = fixture.provider();
        int before = provider.calls();
        var current = draftTag(author);
        for (int index = 0; index < 21; index++) {
            post(author, COLLECTION, creation(current), 201);
        }
        var page = device.sourceRequest("GET", COLLECTION + "?limit=20", null, null, 200);
        assertThat((List<?>)object(JsonReader.parse(page.body())).get("items")).hasSize(20);
        fixture.server().builderMeasurements().verifyRead(page, "pipeline_bindings", "conversations");
        var head = post(author, COLLECTION, creation(current), 201);
        String path = COLLECTION + "/" + head.get("id");
        provider.holdNext();
        try {
            var submitted = post(author, path + "/turns", submit(head, "Prepare the order model."), 202);
            assertThat(provider.awaitEntered(Duration.ofSeconds(12))).isTrue();
            var actual = get(device, path);
            device.sourceRequest("DELETE", path, null, tag(head), 412);
            var removed = device.sourceRequest("DELETE", path, null, tag(actual), 204);
            var measurements = fixture.server().builderMeasurements();
            assertThat(measurements.commands(removed)).containsEntry("ai_conversations.find", 1L)
                    .containsEntry("ai_parts.insert", 1L).containsEntry("ai_attempts.update", 1L);
            var replay = author.sourceRequest("DELETE", path, null, tag(actual), 204);
            assertThat(measurements.commands(replay)).containsEntry("ai_conversations.find", 1L)
                    .doesNotContainKeys("ai_conversations.update", "ai_parts.insert", "ai_attempts.update");
            author.sourceRequest("GET", attempt(path, submitted), null, null, 404);
        } finally {
            provider.release();
        }
        assertThat(provider.calls()).isEqualTo(before + 1);
        author.sourceRequest("GET", path, null, null, 404);
    }

    private static void verifyRejectionRace(BuilderIntegrationFixture fixture, ControlPlane device, HttpClient http)
            throws Exception {
        var author = fixture.control();
        var first = post(author, COLLECTION, creation(draftTag(author)), 201);
        String path = COLLECTION + "/" + first.get("id");
        fixture.provider().reset();
        var accepted = post(author, path + "/turns", submit(first, "Restore the full customer."), 202);
        String attempt = attempt(path, accepted);
        device.sourceRequest("GET", attempt + "/events", null, null, 200);
        var head = get(author, path);
        var event = ((List<?>)get(device, attempt).get("parts")).stream().map(BuilderConversationIT::object)
                .filter(p -> "data-proposal".equals(p.get("type"))).findFirst().orElseThrow();
        var body = BuilderFixtureWizard.candidate(get(author, ROOT + "/draft"),
                object(object(event.get("data")).get("candidateWizard")));
        var proof = review(author, path, head, body);
        String reject = path + "/proposals/" + object(head.get("proposal")).get("id") + ":reject";
        String rejectKey = key(), applyKey = key();
        var request = Map.of("expectedVersion", head.get("version"), "actionKey", rejectKey);
        try (var pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var barrier = new java.util.concurrent.CyclicBarrier(2);
            var saving = pool.submit(() -> {
                barrier.await(10, java.util.concurrent.TimeUnit.SECONDS);
                return save(http, fixture, proof, body, applyKey).statusCode();
            });
            var rejecting = pool.submit(() -> {
                barrier.await(10, java.util.concurrent.TimeUnit.SECONDS);
                return device.sourceResponse("POST", reject, request, null).statusCode();
            });
            boolean applied = saving.get() == 200;
            assertThat(saving.get()).isEqualTo(applied ? 200 : 412);
            assertThat(rejecting.get()).isEqualTo(applied ? 412 : 204);
            String disposition = applied ? "applied" : "rejected";
            assertThat(object(get(device, path).get("proposal"))).containsEntry("status", disposition);
            assertThat(get(author, path + "/actions/" + (applied ? applyKey : rejectKey))).containsEntry("status", disposition);
            assertThat(get(author, ROOT + "/draft")).containsEntry("revision", applied ? 4L : 3L);
            assertThat(fixture.provider().calls()).isOne();
        }
    }

    private static void verifyWindowAndReplay(BuilderIntegrationFixture fixture, ControlPlane device) throws Exception {
        var author = fixture.control();
        var provider = fixture.provider();
        var head = post(author, COLLECTION, creation(draftTag(author)), 201);
        String path = COLLECTION + "/" + head.get("id");
        int baseline = provider.calls();
        var first = answer(fixture, path, "Always retain the item quantity.");
        var decision = submit(get(device, path), null);
        decision.put("decision", Map.of("type", "confirm", "sourceTurnId", first.get("turnId"),
                "attemptId", first.get("attemptId")));
        post(device, path + "/turns", decision, 200);
        assertThat(provider.calls()).isEqualTo(baseline + 1);
        answer(fixture, path, "oldest-eligible-group " + "x".repeat(12000));
        answer(fixture, path, "middle-eligible-group " + "y".repeat(12000));
        answer(fixture, path, "newest-eligible-group " + "z".repeat(12000));
        String wide = provider.requests().getLast();
        assertThat(wide).contains("oldest-eligible-group", "middle-eligible-group", "newest-eligible-group");
        provider.modelWindow(wide.getBytes(java.nio.charset.StandardCharsets.UTF_8).length + 8192 + 2048 - 6000);
        answer(fixture, path, "Use the smaller window.");
        String narrow = provider.requests().getLast();
        assertThat(narrow).contains("Always retain the item quantity.", "newest-eligible-group", "middle-eligible-group")
                .doesNotContain("oldest-eligible-group");
        provider.modelWindow(1_000_000);
        answer(fixture, path, "Use the larger window.");
        assertThat(provider.requests().getLast()).contains("Always retain the item quantity.", "oldest-eligible-group",
                "middle-eligible-group", "newest-eligible-group", "Use the smaller window.");
        assertThat(provider.calls()).isEqualTo(baseline + 6);
        var transcript = get(device, path + "/messages");
        assertThat((List<?>)transcript.get("items")).hasSize(7);
        assertThat(get(author, path + "/messages")).isEqualTo(transcript);
        for (int limit : List.of(1, 20)) {
            fixture.server().builderMeasurements().verifyRead(
                    device.sourceRequest("GET", path + "/messages?limit=" + limit, null, null, 200),
                    "pipeline_bindings", "conversations", "turns", "attempts", "parts");
        }
        provider.modelWindow(10241);
        var refused = post(device, path + "/turns", submit(get(device, path), "Over budget."), 202);
        var stream = author.sourceRequest("GET", attempt(path, refused) + "/events", null, null, 200);
        assertThat(stream.body()).contains("failed", io.tapstate.control.core.ControlError.AI_CONTEXT_TOO_LARGE.code());
        assertThat(provider.calls()).isEqualTo(baseline + 6);
        provider.modelWindow(1_000_000);
        provider.answerNext("a ".repeat(700) + "pass", "word=private-output-canary");
        var unsafe = post(device, path + "/turns", submit(get(device, path), "Check the output."), 202);
        var hidden = author.sourceRequest("GET", attempt(path, unsafe) + "/events", null, null, 200);
        String providerFailure = io.tapstate.control.core.ControlError.AI_PROVIDER_FAILED.code();
        assertThat(hidden.body()).contains("failed", providerFailure).doesNotContain("private-output-canary");
        assertThat(get(device, attempt(path, unsafe)).toString()).contains(providerFailure).doesNotContain("private-output-canary");
        assertThat(get(author, path + "/messages").toString()).doesNotContain("private-output-canary");
        assertThat(provider.calls()).isEqualTo(baseline + 7);
        for (var label : List.of("refresh_token", "client_secret")) {
            provider.answerNext("safe ".repeat(240) + label.substring(0, 5), label.substring(5) + "=private-label-canary");
            var blocked = post(device, path + "/turns", submit(get(device, path), "Inspect the reply."), 202);
            String endpoint = attempt(path, blocked);
            assertThat(author.sourceRequest("GET", endpoint + "/events", null, null, 200).body())
                    .contains("failed", providerFailure).doesNotContain("private-label-canary");
            assertThat(get(device, endpoint).toString()).contains(providerFailure).doesNotContain("private-label-canary");
            assertThat(get(author, path + "/messages").toString()).doesNotContain("private-label-canary");
        }
        for (String prefix : List.of("https://user:", "redis://:")) {
            provider.answerNext("safe ".repeat(240) + prefix + "private-uri-canary", "@host");
            var leaking = post(device, path + "/turns", submit(get(device, path), "Inspect the link."), 202);
            String target = attempt(path, leaking);
            assertThat(author.sourceRequest("GET", target + "/events", null, null, 200).body())
                    .contains("failed", providerFailure).doesNotContain("private-uri-canary");
            assertThat(get(device, target).toString()).contains(providerFailure).doesNotContain("private-uri-canary");
            assertThat(get(author, path + "/messages").toString()).doesNotContain("private-uri-canary");
        }
    }

    private static Map<String,Object> answer(BuilderIntegrationFixture fixture, String path, String text) {
        var author = fixture.control();
        fixture.provider().answerNext("Acknowledged.");
        var accepted = post(author, path + "/turns", submit(get(author, path), text), 202);
        var events = author.sourceRequest("GET", attempt(path, accepted) + "/events", null, null, 200);
        assertThat(events.body()).contains("Acknowledged.", "completed");
        return accepted;
    }

    private static void retryAndStop(BuilderIntegrationFixture fixture, ControlPlane device, String path, EventReader reader) throws Exception {
        var author = fixture.control();
        var provider = fixture.provider();
        int before = provider.calls();
        provider.failNext(503);
        var submitted = post(author, path + "/turns", submit(get(author, path), "Adjust my model."), 202);
        String attempt = attempt(path, submitted);
        device.sourceRequest("GET", attempt + "/events", null, null, 200);
        var failed = get(author, attempt);
        assertThat(failed.get("state")).isEqualTo("failed");
        assertThat(failed.toString()).doesNotContain("stage=validation", "data-proposal");
        var retry = Map.of("actionKey", key(), "expectedVersion", get(device, path).get("version"),
                "expectedAttempt", submitted.get("attemptId"));
        String turn = path + "/turns/" + submitted.get("turnId");
        provider.holdNext();
        try {
            var retried = post(device, turn + ":retry", retry, 202);
            assertThat(provider.awaitEntered(Duration.ofSeconds(12))).isTrue();
            assertThat(post(author, turn + ":retry", retry, 202)).isEqualTo(retried);
            var stop = Map.of("actionKey", key(), "expectedVersion", get(author, path).get("version"),
                    "expectedAttempt", retried.get("attemptId"));
            var cancelled = post(author, turn + ":stop", stop, 200);
            assertThat(cancelled.get("state")).isEqualTo("cancelled");
            assertThat(post(device, turn + ":stop", stop, 200)).isEqualTo(cancelled);
            assertThat(get(device, attempt(path, retried))).containsEntry("state","cancelled");
            for (int i = 0; i < 3; i++) {
                String another = key();
                var observe = Map.of("actionKey", another, "expectedVersion", cancelled.get("version"),
                        "expectedAttempt", retried.get("attemptId"));
                assertThat(post(device, turn + ":stop", observe, 200)).isEqualTo(cancelled);
                device.sourceRequest("GET", path + "/actions/" + another, null, null, 404);
            }
        } finally {
            provider.release();
        }
        assertThat(get(device, attempt)).isEqualTo(failed);
        var page = get(device, path + "/messages");
        var turnRow = object(((List<?>)page.get("items")).getFirst());
        assertThat(turnRow).containsEntry("previousAttemptId","1").containsEntry("attemptId","2");
        assertThat(provider.calls()).isEqualTo(before + 2);
        var edited = submit(get(author, path), "Rebuild the order model.");
        edited.put("editedTurnId", submitted.get("turnId"));
        var branch = post(author, path + "/turns", edited, 202);
        assertThat(reader.read(device, attempt(path, branch)))
                .contains("data-proposal");
        var messages = get(device, path + "/messages");
        String previous = (String)object(((List<?>)messages.get("items")).getFirst()).get("previousBranchId");
        var head = get(author, path);
        assertThat(get(device, path + "/messages?branch=" + previous)).isEqualTo(page);
        assertThat(get(author, path)).isEqualTo(head);
        assertThat(get(author, ROOT + "/draft")).containsEntry("revision",3L);
        var pending = object(head.get("proposal"));
        assertThat(pending).containsEntry("status","pending");
        var publishing = post(author, ROOT + "/draft:publish", Map.of("revision",3), 200);
        assertThat(publishing).containsEntry("published", true);
        var after = get(device, path);
        assertThat(after).containsEntry("version",head.get("version")).containsEntry("draftRevision",3L);
        assertThat(object(after.get("proposal"))).containsEntry("status","stale");
        device.sourceRequest("POST", path + "/proposals/" + pending.get("id") + ":review",
                Map.of("draft",get(author, ROOT + "/draft"),"draftETag",head.get("draftETag"),
                        "expectedVersion",head.get("version")), null, 412);
        assertThat(provider.calls()).isEqualTo(before + 3);
    }

    private static String tag(Map<String,Object> head) { return "\"" + head.get("version") + "\""; }
    private static String draftTag(ControlPlane api) {
        return api.sourceRequest("GET", ROOT + "/draft", null, null, 200).headers().firstValue("ETag").orElseThrow();
    }
    private static Map<String, String> creation(String draftETag) {
        return Map.of("createKey", System.currentTimeMillis() + ":" + key(), "draftETag", draftETag);
    }
    private static String key() { return UUID.randomUUID().toString(); }

    private static Map<String,Object> submit(Map<String,Object> head, String text) {
        var result = new LinkedHashMap<String,Object>();
        result.put("expectedVersion", head.get("version"));
        result.put("clientTurnId", key());
        result.put("branchId", head.get("branchId"));
        result.put("revision", head.get("draftRevision"));
        result.put("draftETag", head.get("draftETag"));
        result.put("capability","pipeline-assist");
        if (text != null) result.put("text",text);
        return result;
    }

    private static String attempt(String path, Map<String,Object> accepted) {
        return path + "/turns/" + accepted.get("turnId") + "/attempts/" + accepted.get("attemptId");
    }

    private static Map<String,Object> draft(BuilderIntegrationFixture fixture, Map<String,Object> snapshot) {
        var event = ((List<?>)snapshot.get("parts")).stream().map(BuilderConversationIT::object)
                .filter(p -> "data-proposal".equals(p.get("type"))).findFirst().orElseThrow();
        return BuilderFixtureWizard.candidate(fixture.original(), object(object(event.get("data")).get("candidateWizard")));
    }

    private static Map<String,Object> review(ControlPlane api, String path, Map<String,Object> head, Map<String,Object> body) {
        return post(api, path + "/proposals/" + object(head.get("proposal")).get("id") + ":review",
                Map.of("draft",body,"draftETag",head.get("draftETag"),"expectedVersion",head.get("version")),200);
    }

    private static HttpResponse<String> save(HttpClient http, BuilderIntegrationFixture fixture, Map<String,Object> proof,
                                             Map<String,Object> body, String key) throws Exception {
        return http.send(HttpRequest.newBuilder(fixture.server().baseUrl().resolve(ROOT + "/draft"))
                .timeout(Duration.ofSeconds(20)).header("Content-Type","application/json")
                .header("Authorization", "Bearer " + fixture.control().credential())
                .header("If-Match", (String)proof.get("draftETag"))
                .header("X-AI-Review", (String)proof.get("reviewToken")).header("X-AI-Action-Key", key)
                .PUT(HttpRequest.BodyPublishers.ofString(JsonWriter.write(body))).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static Map<String,Object> post(ControlPlane api, String path, Map<String,?> body, int expected) {
        return object(JsonReader.parse(api.sourceRequest("POST",path,body,null,expected).body()));
    }
    private static Map<String,Object> get(ControlPlane api, String path) {
        return object(JsonReader.parse(api.sourceRequest("GET",path,null,null,200).body()));
    }
    @SuppressWarnings("unchecked") private static Map<String,Object> object(Object value) {
        return (Map<String,Object>)value;
    }
}
