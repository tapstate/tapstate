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
        try (var fixture = new BuilderIntegrationFixture(); var http = HttpClient.newHttpClient()) {
            var author = fixture.control();
            var device = new ControlPlane(fixture.server().baseUrl());
            device.login("e2e", "e2e-password");
            var create = Map.of("createKey", System.currentTimeMillis() + ":" + UUID.randomUUID());
            var first = post(author, COLLECTION, create, 201);
            String path = COLLECTION + "/" + first.get("id");
            assertThat(post(device, COLLECTION, create, 201).get("id")).isEqualTo(first.get("id"));
            var sibling = post(author, COLLECTION, Map.of("createKey", System.currentTimeMillis() + ":" + UUID.randomUUID(),
                    "title", "Second conversation"), 201);
            device.sourceRequest("GET", path.replace(BuilderIntegrationFixture.PIPELINE, "builder_existing"), null, null, 404);
            for (String mixed : List.of("Use {\"name\":\"private-sample\"}", "[{\"id\":42}]")) {
                var unsafe = submit(first, mixed);
                for (var explicit : List.of(false, true)) {
                    if (explicit) unsafe.put("inputFormat", "text");
                    else unsafe.remove("inputFormat");
                    author.sourceRequest("POST", path + "/turns", unsafe, null, 400);
                }
            }
            assertThat(get(device, path)).containsEntry("version", first.get("version"));
            assertThat(fixture.provider().requests()).noneMatch(r -> r.contains("private-sample"));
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
            var stream = device.sourceRequest("GET", attempt + "/events", null, null, 200).body();
            assertThat(stream).contains("data-proposal", "finish").doesNotContain("reasoning");
            var snapshot = get(author, attempt);
            assertThat(snapshot.get("state")).isEqualTo("completed");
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
            var proof = review(author, path, head, body);
            var changed = new LinkedHashMap<>(body);
            changed.put("name", "unreviewed");
            assertThat(save(http, fixture, proof, changed, key()).statusCode()).isEqualTo(412);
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
            device.sourceRequest("GET", second + "/events", null, null, 200);
            var mutation = draft(fixture, get(device, second));
            var current = get(device, path);
            var reviewed = review(device, path, current, mutation);
            String action = key();
            assertThat(save(http, fixture, reviewed, mutation, action).statusCode()).isEqualTo(200);
            assertThat(save(http, fixture, reviewed, mutation, action).statusCode()).isEqualTo(200);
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
            assertThat(fixture.provider().calls()).isEqualTo(2);
            var delete = get(author, path);
            author.sourceRequest("DELETE", path, null, tag(delete), 204);
            device.sourceRequest("GET", path, null, null, 404);
            device.sourceRequest("GET", attempt, null, null, 404);
            String other = COLLECTION + "/" + sibling.get("id");
            assertThat(get(device, other)).containsEntry("title","Second conversation");
            retryAndStop(fixture, device, other);
        }
    }

    private static void retryAndStop(BuilderIntegrationFixture fixture, ControlPlane device, String path) throws Exception {
        var author = fixture.control();
        var provider = fixture.provider();
        int before = provider.calls();
        provider.failNext(503);
        var submitted = post(author, path + "/turns", submit(get(author, path), "Adjust my model."), 202);
        String attempt = attempt(path, submitted);
        device.sourceRequest("GET", attempt + "/events", null, null, 200);
        var failed = get(author, attempt);
        assertThat(failed.get("state")).isEqualTo("failed");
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
        device.sourceRequest("GET", attempt(path, branch) + "/events", null, null, 200);
        var messages = get(device, path + "/messages");
        String previous = (String)object(((List<?>)messages.get("items")).getFirst()).get("previousBranchId");
        var head = get(author, path);
        assertThat(get(device, path + "/messages?branch=" + previous)).isEqualTo(page);
        assertThat(get(author, path)).isEqualTo(head);
        assertThat(get(author, ROOT + "/draft")).containsEntry("revision",3L);
    }

    private static String tag(Map<String,Object> head) { return "\"" + head.get("version") + "\""; }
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
