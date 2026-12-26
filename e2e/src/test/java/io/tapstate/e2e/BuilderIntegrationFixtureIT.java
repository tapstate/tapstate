package io.tapstate.e2e;

import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClients;
import io.tapstate.core.common.JsonReader;
import io.tapstate.control.restapi.BuilderFixtureWizard;
import io.tapstate.testsupport.DockerGate;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

/** Real authenticated source, model transport, proposal compilation and bounded document previews. */
class BuilderIntegrationFixtureIT {
    @BeforeAll static void prerequisites() {
        DockerGate.require();
        RealConnectorGate.require("mysql", "mongodb");
    }

    @Test void realSourceModelReviewKeepsPreviewSeparateFromExplicitBusinessActions() throws Exception {
        try (var fixture = new BuilderIntegrationFixture(true)) {
            assertReadOnlyModelDesign(fixture);
            explicitBusinessActions(fixture);
        }
    }

    static void assertReadOnlyModelDesign(BuilderIntegrationFixture fixture) throws Exception {
        assertBrowserAuthentication(fixture);
        var control = fixture.control();
        var capabilities = control.sourceRequest("GET", "/api/pipelines/" + BuilderIntegrationFixture.PIPELINE + "/ai/capabilities",
                null, null, 200);
        assertThat(object(JsonReader.parse(capabilities.body()))).containsEntry("persistentConversations", true);
        String prompt = "Create one document per order with a customer object and all line items.";
        var first = control.sourceRequest("POST", "/api/pipelines/" + BuilderIntegrationFixture.PIPELINE + "/draft:assistant",
                Map.of("revision", 1, "messages", List.of(Map.of("role", "user", "text", prompt))), null, 200);
        var firstProposal = proposal(first.body());
        var firstCandidate = BuilderFixtureWizard.candidate(fixture.original(), object(firstProposal.get("candidateWizard")));
        var before = preview(control, firstCandidate, "original");
        assertThat(before).hasSize(3);
        assertThat(byId(before, 30000)).doesNotContainKey("customer");
        var order = byId(before, 10086);
        assertThat(object(order.get("customer"))).containsKeys("id", "name", "phone", "city", "level", "future_field");
        assertThat((List<?>) order.get("items")).hasSize(2);
        assertThat(numeric(order.get("total"))).isEqualTo(727);

        var second = control.sourceRequest("POST", "/api/pipelines/" + BuilderIntegrationFixture.PIPELINE + "/draft:assistant",
                Map.of("revision", 1, "workingWizard", firstProposal.get("candidateWizard"), "messages", List.of(
                        Map.of("role", "user", "text", prompt), Map.of("role", "assistant", "text", "One document per order."),
                        Map.of("role", "user", "text", "Keep only customer name and phone. Leave the items unchanged."))), null, 200);
        var secondProposal = proposal(second.body());
        var secondCandidate = BuilderFixtureWizard.candidate(fixture.original(), object(secondProposal.get("candidateWizard")));
        var after = preview(control, secondCandidate, "projected");
        assertThat(after).hasSize(3);
        var unmatched = new java.util.LinkedHashMap<>(byId(before, 30000));
        unmatched.put("customer", null);
        assertThat(byId(after, 30000)).isEqualTo(unmatched);
        for (long id : new long[]{10086, 20000}) {
            var original = byId(before, id);
            var projected = byId(after, id);
            var expected = new java.util.LinkedHashMap<>(original);
            var customer = object(original.get("customer"));
            expected.put("customer", Map.of("name", customer.get("name"), "phone", customer.get("phone")));
            assertThat(projected).isEqualTo(expected);
        }
        assertThat(fixture.provider().calls()).isEqualTo(2);
        assertThat(String.join("\n", fixture.provider().requests()))
                .contains("orders", "customers", "order_items", "primaryKey")
                .doesNotContain(fixture.sourcePassword(), "future-private-value", "555-0100", "Ada");
        assertThat(control.pipelineDraft(BuilderIntegrationFixture.PIPELINE)).hasValue(fixture.original());
        try (var mongo = MongoClients.create(fixture.targetUri())) {
            var database = mongo.getDatabase(new ConnectionString(fixture.targetUri()).getDatabase());
            assertThat(database.getCollection("order_documents").countDocuments()).isZero();
        }
        durableTurnAndReplay(fixture);
    }

    private static void assertBrowserAuthentication(BuilderIntegrationFixture fixture) throws Exception {
        var cookies = new java.net.CookieManager(null, java.net.CookiePolicy.ACCEPT_ALL);
        try (var client = java.net.http.HttpClient.newBuilder().cookieHandler(cookies).build()) {
            var base = fixture.server().baseUrl();
            var login = java.net.http.HttpRequest.newBuilder(base.resolve("/auth/browser/login"))
                    .header("Origin", base.toString()).header("X-Tapstate-Browser-Request", "1")
                    .header("Content-Type", "application/json")
                    .POST(java.net.http.HttpRequest.BodyPublishers.ofString(io.tapstate.core.common.JsonWriter.write(
                            Map.of("username", "e2e", "password", "e2e-password")))).build();
            var grant = client.send(login, java.net.http.HttpResponse.BodyHandlers.ofString());
            assertThat(grant.statusCode()).as("real browser login: %s", grant.body()).isEqualTo(200);
            assertThat(cookies.getCookieStore().getCookies()).isNotEmpty();
            var exchange = java.net.http.HttpRequest.newBuilder(base.resolve("/auth/browser/session"))
                    .header("Origin", base.toString()).header("X-Tapstate-Browser-Request", "1")
                    .POST(java.net.http.HttpRequest.BodyPublishers.noBody()).build();
            var session = client.send(exchange, java.net.http.HttpResponse.BodyHandlers.ofString());
            assertThat(session.statusCode()).as("real browser session exchange: %s", session.body()).isEqualTo(200);
        }
    }

    private static void durableTurnAndReplay(BuilderIntegrationFixture fixture) {
        var control = fixture.control();
        fixture.provider().reset();
        String root = "/api/pipelines/" + BuilderIntegrationFixture.PIPELINE + "/ai/conversations";
        var created = control.sourceRequest("POST", root, Map.of("createKey", System.currentTimeMillis() + ":" + UUID.randomUUID(), "draftETag", "\"1\"",
                "title", "Backend integration smoke"), null, 201);
        var head = object(JsonReader.parse(created.body()));
        String path = root + "/" + head.get("id");
        var request = Map.<String, Object>of("clientTurnId", UUID.randomUUID().toString(),
                "expectedVersion", head.get("version"), "branchId", head.get("branchId"), "capability", "pipeline-assist",
                "revision", head.get("draftRevision"), "draftETag", head.get("draftETag"),
                "text", "Create one document per order with customer and items.", "inputFormat", "text");
        var accepted = object(JsonReader.parse(control.sourceRequest("POST", path + "/turns", request, null, 202).body()));
        String attempt = path + "/turns/" + accepted.get("turnId") + "/attempts/" + accepted.get("attemptId");
        var events = control.sourceRequest("GET", attempt + "/events", null, null, 200);
        assertThat(proposal(events.body())).containsEntry("valid", true);
        assertThat(events.body()).contains("partSeq", "proposalId", "finish").doesNotContain("reasoning");
        var snapshot = object(JsonReader.parse(control.sourceRequest("GET", attempt, null, null, 200).body()));
        assertThat(snapshot).containsEntry("state", "completed");
        assertThat(fixture.provider().calls()).isEqualTo(1);
        var read = object(JsonReader.parse(control.sourceRequest("GET", path, null, null, 200).body()));
        control.sourceRequest("DELETE", path, null, "\"" + read.get("version") + "\"", 204);
        assertThat(control.pipelineDraft(BuilderIntegrationFixture.PIPELINE)).hasValue(fixture.original());
    }

    private static void explicitBusinessActions(BuilderIntegrationFixture fixture) {
        var control = fixture.control();
        String id = "builder_business";
        var base = BuilderIntegrationFixture.blankDraft(id, "builder_business_output");
        var view = new java.util.LinkedHashMap<>(BuilderIntegrationFixture.candidateView(true));
        view.put("destinationTable", "business_documents");
        var original = control.createPipelineDraft(id, base);
        var reviewed = BuilderFixtureWizard.candidate(original, view);
        var validation = control.sourceRequest("POST", "/api/pipelines/" + id + "/draft:assistant-validate",
                Map.of("revision", 1, "candidateWizard", view), null, 200);
        assertThat(object(JsonReader.parse(validation.body()))).containsEntry("valid", true);
        var read = control.sourceRequest("GET", "/api/pipelines/" + id + "/draft", null, null, 200);
        var saved = control.sourceRequest("PUT", "/api/pipelines/" + id + "/draft", reviewed,
                read.headers().firstValue("ETag").orElseThrow(), 200);
        assertThat(object(JsonReader.parse(saved.body())).get("revision")).isEqualTo(2L);
        var published = object(JsonReader.parse(control.sourceRequest("POST", "/api/pipelines/" + id + "/draft:publish",
                Map.of("revision", 2), null, 200).body()));
        assertThat(published).containsEntry("published", true);
        String hash = (String) published.get("artifactHash");
        int calls = fixture.provider().calls();
        try (var mongo = MongoClients.create(fixture.targetUri())) {
            var target = mongo.getDatabase(new ConnectionString(fixture.targetUri()).getDatabase()).getCollection("business_documents");
            assertThat(target.countDocuments()).isZero();
            var rejected = control.start(id, List.of(), "0".repeat(64));
            assertThat(rejected.status()).isEqualTo(412);
            assertThat(rejected.body()).containsEntry("code", io.tapstate.control.core.PipelineError.VERSION_CONFLICT.code());
            assertThat(target.countDocuments()).isZero();
            assertThat(control.state(id).filter(io.tapstate.core.lifecycle.PipelineState.RUNNING::equals)).isEmpty();
            assertThat(fixture.provider().calls()).isEqualTo(calls);
            var admission = control.start(id, List.of(), hash);
            assertThat(admission.status()).as("explicit start admission: %s", admission.body()).isEqualTo(200);
            assertThat(admission.body()).containsEntry("revision", hash).containsEntry("targetState", "RUNNING");
            Await.until("the current explicit start to run and write its own three orders", Duration.ofSeconds(60),
                    () -> control.state(id).filter(state -> state == io.tapstate.core.lifecycle.PipelineState.RUNNING).isPresent()
                            && target.countDocuments() == 3,
                    () -> "state=" + control.state(id) + ", rows=" + target.countDocuments());
            var order = target.find(new org.bson.Document("id", 10086)).first();
            assertThat(order).isNotNull();
            assertThat(order.get("customer", org.bson.Document.class)).containsOnlyKeys("name", "phone");
            assertThat(order.getList("items", org.bson.Document.class)).hasSize(2);
            var unmatched = target.find(new org.bson.Document("id", 30000)).first();
            assertThat(unmatched).isNotNull().containsEntry("customer", null);
            assertThat(unmatched.getList("items", org.bson.Document.class)).isEmpty();
            assertThat(fixture.provider().calls()).isEqualTo(calls);
            control.stop(id, false);
            Await.until("stop the verified run before closing storage", Duration.ofSeconds(40),
                    () -> control.state(id).filter(io.tapstate.core.lifecycle.PipelineState.STOPPED::equals).isPresent(),
                    () -> "state=" + control.state(id));
        }
    }

    private static List<?> preview(ControlPlane control, Map<String, Object> candidate, String sample) {
        var compiled = control.sourceRequest("POST", "/api/pipelines/" + BuilderIntegrationFixture.PIPELINE + "/draft:preview",
                Map.of("revision", 1, "candidate", candidate), null, 200);
        String dsl = (String) object(JsonReader.parse(compiled.body())).get("dsl");
        var events = control.preview(BuilderIntegrationFixture.PIPELINE, BuilderIntegrationFixture.OUTPUT, 3,
                "builder-" + sample + "-" + UUID.randomUUID(), List.of(new ControlPlane.PreviewDraft("pipeline.tap.yml", dsl)));
        assertThat(events).extracting(event -> event.get("kind")).endsWith("result.completed", "run.completed");
        var result = events.stream().filter(event -> "result.completed".equals(event.get("kind"))).findFirst().orElseThrow();
        return (List<?>) object(result.get("payload")).get("documents");
    }
    private static Map<String, Object> proposal(String stream) {
        return stream.lines().filter(line -> line.startsWith("data: {")).map(line -> object(JsonReader.parse(line.substring(6))))
                .filter(event -> "data-proposal".equals(event.get("type"))).map(event -> object(event.get("data")))
                .findFirst().orElseThrow(() -> new AssertionError("no validated proposal: " + stream));
    }
    private static Map<String, Object> byId(List<?> rows, long id) {
        return rows.stream().map(BuilderIntegrationFixtureIT::object)
                .filter(row -> numeric(row.get("id")) == id).findFirst()
                .orElseThrow(() -> new AssertionError("missing order " + id + " in bounded result " + rows));
    }
    private static long numeric(Object value) {
        if (value instanceof Number number) return number.longValue();
        if (value instanceof Map<?, ?> typed) {
            for (String key : List.of("$numberInt", "$numberLong", "$numberDecimal", "$numberDouble")) {
                if (typed.get(key) instanceof String text) return new java.math.BigDecimal(text).longValueExact();
            }
        }
        throw new AssertionError("unexpected numeric output carrier: " + value);
    }
    @SuppressWarnings("unchecked") private static Map<String, Object> object(Object value) {
        return (Map<String, Object>) value;
    }
}
