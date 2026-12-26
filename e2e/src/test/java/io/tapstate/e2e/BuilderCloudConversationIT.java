package io.tapstate.e2e;

import io.tapstate.core.common.JsonWriter;
import io.tapstate.testsupport.RequiresCloudReleaseInputs;
import io.tapstate.testsupport.RequiresDocker;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

import static io.tapstate.e2e.PipelineBuilderAssistantProviderSettingsIT.object;
import static io.tapstate.e2e.PipelineBuilderAssistantProviderSettingsIT.seedDraft;
import static org.assertj.core.api.Assertions.assertThat;

/** Independent Cloud sessions and organizations share a real configuration store across restart. */
@RequiresDocker
@RequiresCloudReleaseInputs
class BuilderCloudConversationIT {
    private static final String TEST_KEY = "sk-e2e-provider-key-sentinel";

    @Test
    void cloudConversationsRemainPrivateAcrossDevicesUsersPipelinesAndRestart() throws Exception {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var requests = new java.util.concurrent.CopyOnWriteArrayList<java.util.List<Map<String, String>>>();
        io.tapstate.control.core.AiProviderClient provider = new io.tapstate.control.core.AiProviderClient() {
            public void check(io.tapstate.control.core.AiProviderSettings settings) { }
            public java.util.Optional<Map<String, Object>> propose(io.tapstate.control.core.AiProviderSettings settings,
                    java.util.List<Map<String, String>> messages, Map<String, Object> context,
                    java.util.function.Consumer<String> text) {
                calls.incrementAndGet();
                requests.add(java.util.List.copyOf(messages));
                text.accept("Private completed answer.");
                return java.util.Optional.empty();
            }
            public java.util.Optional<Map<String, Object>> proposeBudgeted(
                    io.tapstate.control.core.AiProviderSettings settings,
                    java.util.List<java.util.List<Map<String, String>>> history, String latestInput,
                    Map<String, Object> context, io.tapstate.control.core.AiProviderClient.Output output) {
                var messages = new java.util.ArrayList<Map<String, String>>();
                history.forEach(messages::addAll);
                messages.add(Map.of("role", "user", "content", latestInput));
                return propose(settings, messages, context, output);
            }
        };
        try (var storage = PreparedNativeStore.createCloud(); var runtime = new AtlasRuntime(storage)) {
            String firstPath;
            String siblingPath;
            String attemptPath;
            String authorCookie;
            Map<String, Object> originalDraft;
            Map<String, Object> firstMessages;
            Map<String, Object> siblingMessages;
            try (var server = runtime.launch(Tiers.IN_PROCESS, java.util.List.of(BuilderCommandMeasurements.SOURCE), provider);
                    var configuration = io.tapstate.adapters.mongostore.MongoConfigurationDomain.open(
                            new io.tapstate.adapters.mongostore.MongoConnectionSettings(storage.configurationUri(), null,
                                    java.time.Duration.ofSeconds(5)), storage.clusterId());
                    var cache = io.tapstate.adapters.mongostore.MongoCacheDomain.connect(
                            configuration.bindings().load().orElseThrow().cache(), java.time.Duration.ofSeconds(5),
                            "cloud-conversation-models")) {
                var author = runtime.control(server, true);
                var device = cloudDevice(runtime, server);
                assertThat(device.credential()).isNotEqualTo(author.credential());
                authorCookie = author.credential();
                seedDraft(configuration.artifacts(), cache.schemas(
                        configuration.bindings().cachePreparation().orElseThrow().businessScope(), () -> {}), author);
                originalDraft = conversationGet(author, "/api/pipelines/blank_auto/draft");
                var otherDraft = new LinkedHashMap<String, Object>(originalDraft);
                otherDraft.put("pipelineId", "other_private_pipeline");
                otherDraft.remove("revision");
                author.createPipelineDraft("other_private_pipeline", otherDraft);
                author.sourceRequest("PUT", "/api/ai-provider-settings", Map.of("providerId", "openai-compatible",
                        "model", "e2e-model", "apiKey", TEST_KEY), null, 204);
                String collection = "/api/pipelines/blank_auto/ai/conversations";
                var create = Map.of("createKey", System.currentTimeMillis() + ":" + UUID.randomUUID(), "draftETag", "\"1\"",
                        "title", "Private first conversation");
                var first = conversationPost(author, collection, create, 201);
                assertThat(conversationPost(device, collection, create, 201)).isEqualTo(first);
                var sibling = conversationPost(device, collection, Map.of(
                        "createKey", System.currentTimeMillis() + ":" + UUID.randomUUID(), "draftETag", "\"1\"",
                        "title", "Private second conversation"), 201);
                firstPath = collection + "/" + first.get("id");
                siblingPath = collection + "/" + sibling.get("id");
                var accepted = conversationPost(author, firstPath + "/turns",
                        conversationInput(first, "First private question."), 202);
                attemptPath = firstPath + "/turns/" + accepted.get("turnId") + "/attempts/" + accepted.get("attemptId");
                assertCompletedReply(server, device, attemptPath);
                assertThat(conversationGet(author, attemptPath)).containsEntry("state", "completed");
                var siblingAccepted = conversationPost(device, siblingPath + "/turns",
                        conversationInput(sibling, "Second independent question."), 202);
                String siblingAttempt = siblingPath + "/turns/" + siblingAccepted.get("turnId")
                        + "/attempts/" + siblingAccepted.get("attemptId");
                assertCompletedReply(server, author, siblingAttempt);
                var firstHead = conversationGet(author, firstPath);
                device.sourceRequest("PATCH", firstPath, Map.of("title", "Manually named private discussion"),
                        "\"" + firstHead.get("version") + "\"", 200);
                firstMessages = conversationGet(device, firstPath + "/messages");
                siblingMessages = conversationGet(author, siblingPath + "/messages");
                assertThat(JsonWriter.write(firstMessages)).contains("First private question.")
                        .doesNotContain("Second independent question.");
                assertThat(JsonWriter.write(siblingMessages)).contains("Second independent question.")
                        .doesNotContain("First private question.");
                var head = conversationGet(author, firstPath);
                assertThat(conversationGet(device, firstPath)).isEqualTo(head);
                String cursor = (String) conversationGet(author, collection + "?limit=1").get("nextCursor");
                assertThat(cursor).isNotBlank();
                var secondPage = conversationGet(device, collection + "?limit=1&cursor=" + cursor);
                assertThat((java.util.List<?>) secondPage.get("items")).hasSize(1);
                runtime.builderMeasurements(server).verifyRead(
                        device.sourceRequest("GET", firstPath + "/messages", null, null, 200),
                        "pipeline_bindings", "conversations", "turns", "attempts", "parts");
                runtime.userId("other-cloud-author");
                var stranger = cloudDevice(runtime, server);
                assertThat((java.util.List<?>) conversationGet(stranger, collection).get("items")).isEmpty();
                assertConversationDenied(stranger, firstPath, attemptPath, accepted);
                stranger.sourceRequest("GET", collection + "?cursor=" + cursor, null, null, 400);
                author.sourceRequest("GET", firstPath.replace("blank_auto", "other_private_pipeline"), null, null, 404);
                author.sourceRequest("GET", "/api/pipelines/other_private_pipeline/ai/conversations?cursor=" + cursor,
                        null, null, 400);
                runtime.userId(AtlasRuntime.USER);
                runtime.organizationId("other-cloud-organization");
                var otherOrganization = cloudDevice(runtime, server);
                assertThat((java.util.List<?>) conversationGet(otherOrganization, collection).get("items")).isEmpty();
                assertConversationDenied(otherOrganization, firstPath, attemptPath, accepted);
                runtime.organizationId("atlas-data-org");
                assertThat(conversationGet(author, firstPath)).isEqualTo(head);
                assertThat(conversationGet(author, "/api/pipelines/blank_auto/draft")).isEqualTo(originalDraft);
                assertThat(calls).hasValue(2);
            }
            try (var restarted = runtime.launch(Tiers.IN_PROCESS, java.util.List.of(), provider)) {
                var restored = new ControlPlane(restarted.baseUrl());
                restored.useCloudSessionCookie(authorCookie);
                var device = cloudDevice(runtime, restarted);
                assertThat(conversationGet(restored, firstPath)).containsEntry("title", "Manually named private discussion");
                assertThat(conversationGet(device, firstPath + "/messages")).isEqualTo(firstMessages);
                assertThat(conversationGet(device, siblingPath + "/messages")).isEqualTo(siblingMessages);
                assertCompletedReply(restarted, device, attemptPath);
                for (String path : java.util.List.of(firstPath, siblingPath)) {
                    var continued = conversationPost(device, path + "/turns", conversationInput(
                            conversationGet(device, path), "Continue this private discussion."), 202);
                    assertCompletedReply(restarted, device, path + "/turns/" + continued.get("turnId")
                            + "/attempts/" + continued.get("attemptId"));
                }
                assertThat(JsonWriter.write(requests.get(2))).contains("First private question.")
                        .doesNotContain("Second independent question.");
                assertThat(JsonWriter.write(requests.get(3))).contains("Second independent question.")
                        .doesNotContain("First private question.");
                siblingMessages = conversationGet(device, siblingPath + "/messages");
                var head = conversationGet(device, firstPath);
                device.sourceRequest("DELETE", firstPath, null, "\"" + head.get("version") + "\"", 204);
                restored.sourceRequest("GET", firstPath, null, null, 404);
                restored.sourceRequest("GET", attemptPath + "/events", null, null, 404);
                assertThat(conversationGet(restored, siblingPath + "/messages")).isEqualTo(siblingMessages);
                assertThat(conversationGet(restored, "/api/pipelines/blank_auto/draft")).isEqualTo(originalDraft);
                assertThat(calls).hasValue(4);
            }
        }
    }

    @Test
    void revokingTheInitiatingSessionStopsBlockedGenerationAndAnOpenStream() throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var returned = new java.util.concurrent.CountDownLatch(1);
        String sentinel = "RevocationLeakSentinel";
        var emitted = new java.util.concurrent.atomic.AtomicBoolean();
        io.tapstate.control.core.AiProviderClient provider = new io.tapstate.control.core.AiProviderClient() {
            public void check(io.tapstate.control.core.AiProviderSettings settings) { }
            public java.util.Optional<Map<String, Object>> propose(io.tapstate.control.core.AiProviderSettings settings,
                    java.util.List<Map<String, String>> messages, Map<String, Object> context,
                    java.util.function.Consumer<String> output) { throw new AssertionError("budgeted entry required"); }
            public java.util.Optional<Map<String, Object>> proposeBudgeted(io.tapstate.control.core.AiProviderSettings settings,
                    java.util.List<java.util.List<Map<String, String>>> history, String text,
                    Map<String, Object> context, io.tapstate.control.core.AiProviderClient.Output output) {
                entered.countDown();
                try {
                    if (!release.await(15, java.util.concurrent.TimeUnit.SECONDS)) throw new AssertionError("provider not released");
                    emitted.set(true);
                    output.accept(sentinel + " ");
                    return java.util.Optional.empty();
                } catch (InterruptedException ex) { Thread.currentThread().interrupt(); throw new AssertionError(ex); }
                finally { returned.countDown(); }
            }
        };
        try (var storage = PreparedNativeStore.createCloud(); var runtime = new AtlasRuntime(storage);
                var server = runtime.launch(Tiers.IN_PROCESS, java.util.List.of(), provider);
                var configuration = io.tapstate.adapters.mongostore.MongoConfigurationDomain.open(
                        new io.tapstate.adapters.mongostore.MongoConnectionSettings(storage.configurationUri(), null,
                                java.time.Duration.ofSeconds(5)), storage.clusterId());
                var cache = io.tapstate.adapters.mongostore.MongoCacheDomain.connect(configuration.bindings().load().orElseThrow().cache(),
                        java.time.Duration.ofSeconds(5), "revocation-models");
                var http = java.net.http.HttpClient.newHttpClient();
                var readers = java.util.concurrent.Executors.newSingleThreadExecutor()) {
            var author = runtime.control(server, true);
            var device = cloudDevice(runtime, server);
            seedDraft(configuration.artifacts(), cache.schemas(
                    configuration.bindings().cachePreparation().orElseThrow().businessScope(), () -> {}), author);
            author.sourceRequest("PUT", "/api/ai-provider-settings", Map.of("providerId", "openai-compatible",
                    "model", "e2e-model", "apiKey", TEST_KEY), null, 204);
            var head = conversationPost(author, "/api/pipelines/blank_auto/ai/conversations", Map.of(
                    "createKey", System.currentTimeMillis() + ":" + UUID.randomUUID(), "draftETag", "\"1\""), 201);
            String path = "/api/pipelines/blank_auto/ai/conversations/" + head.get("id");
            var accepted = conversationPost(author, path + "/turns", conversationInput(head, "Explain my draft."), 202);
            assertThat(entered.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            String attempt = path + "/turns/" + accepted.get("turnId") + "/attempts/" + accepted.get("attemptId");
            var response = http.send(java.net.http.HttpRequest.newBuilder(server.baseUrl().resolve(attempt + "/events"))
                    .timeout(java.time.Duration.ofSeconds(15)).header("Cookie", author.credential()).GET().build(),
                    java.net.http.HttpResponse.BodyHandlers.ofInputStream());
            assertThat(response.statusCode()).isEqualTo(200);
            try (var input = response.body()) {
                var reader = new java.io.BufferedReader(new java.io.InputStreamReader(input, java.nio.charset.StandardCharsets.UTF_8));
                assertThat(reader.readLine()).startsWith("id:");
                author.sourceRequest("POST", "/auth/logout", null, null, 204);
                author.sourceRequest("GET", path, null, null, 401);
                var remaining = readers.submit(() -> {
                    var body = new StringBuilder();
                    for (String line; (line = reader.readLine()) != null;) {
                        body.append(line);
                        if (line.contains(sentinel)) break;
                    }
                    return body.toString();
                });
                release.countDown();
                assertThat(returned.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                assertThat(emitted).as("provider attempted late output after explicit release").isTrue();
                assertThat(remaining.get(10, java.util.concurrent.TimeUnit.SECONDS)).doesNotContain(sentinel);
                assertThat(JsonWriter.write(conversationGet(device, attempt))).doesNotContain(sentinel);
                assertThat(conversationGet(device, "/api/pipelines/blank_auto/draft")).containsEntry("revision", 1L);
            }
        } finally { release.countDown(); }
    }

    private static void assertCompletedReply(ServerHandle server, ControlPlane user, String attempt) throws Exception {
        var text = new StringBuilder();
        String after = null;
        long sequence = 0;
        // A subscription has a bounded lifetime. Resume an incomplete window at the last received frame.
        try (var http = java.net.http.HttpClient.newHttpClient()) {
            for (int window = 0; window < 3; window++) {
                var request = java.net.http.HttpRequest.newBuilder(server.baseUrl().resolve(attempt + "/events"))
                        .header("Cookie", user.credential()).timeout(java.time.Duration.ofSeconds(30));
                if (after != null) request.header("Last-Event-ID", after);
                var response = http.send(request.GET().build(), java.net.http.HttpResponse.BodyHandlers.ofString());
                assertThat(response.statusCode()).isEqualTo(200);
                for (String line : response.body().lines().toList()) {
                    if (line.startsWith("id: ")) after = line.substring(4);
                    if (!line.startsWith("data: ")) continue;
                    var part = object(line.substring(6));
                    assertThat(((Number) part.get("partSeq")).longValue()).isEqualTo(++sequence);
                    if ("text-delta".equals(part.get("type"))) text.append(part.get("delta"));
                    if ("finish".equals(part.get("type"))) {
                        assertThat(part).containsEntry("state", "completed");
                        assertThat(text.toString()).isEqualTo("Private completed answer.");
                        return;
                    }
                }
            }
        }
        throw new AssertionError("Conversation stream did not finish");
    }

    @Test
    void revocationDuringReviewedSaveCannotApplyOrRecordAReceipt() throws Exception {
        var proposal = new java.util.concurrent.atomic.AtomicReference<Map<String, Object>>();
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var armed = new java.util.concurrent.atomic.AtomicBoolean();
        io.tapstate.control.core.AiProviderClient provider = new io.tapstate.control.core.AiProviderClient() {
            public void check(io.tapstate.control.core.AiProviderSettings settings) { }
            public java.util.Optional<Map<String, Object>> propose(io.tapstate.control.core.AiProviderSettings settings,
                    java.util.List<Map<String, String>> messages, Map<String, Object> context,
                    java.util.function.Consumer<String> output) { return java.util.Optional.of(proposal.get()); }
            public java.util.Optional<Map<String, Object>> proposeBudgeted(io.tapstate.control.core.AiProviderSettings settings,
                    java.util.List<java.util.List<Map<String, String>>> history, String text,
                    Map<String, Object> context, io.tapstate.control.core.AiProviderClient.Output output) {
                return java.util.Optional.of(proposal.get());
            }
        };
        try (var storage = PreparedNativeStore.createCloud(); var runtime = new AtlasRuntime(storage);
                var server = runtime.launch(Tiers.IN_PROCESS, java.util.List.of(), provider);
                var configuration = io.tapstate.adapters.mongostore.MongoConfigurationDomain.open(
                        new io.tapstate.adapters.mongostore.MongoConnectionSettings(storage.configurationUri(), null,
                                java.time.Duration.ofSeconds(5)), storage.clusterId());
                var cache = io.tapstate.adapters.mongostore.MongoCacheDomain.connect(configuration.bindings().load().orElseThrow().cache(),
                        java.time.Duration.ofSeconds(5), "review-revocation-models");
                var http = java.net.http.HttpClient.newHttpClient()) {
            var author = runtime.control(server, true);
            var device = cloudDevice(runtime, server);
            proposal.set(seedDraft(configuration.artifacts(), cache.schemas(
                    configuration.bindings().cachePreparation().orElseThrow().businessScope(), () -> {}), author));
            var original = conversationGet(author, "/api/pipelines/blank_auto/draft");
            author.sourceRequest("PUT", "/api/ai-provider-settings", Map.of("providerId", "openai-compatible",
                    "model", "e2e-model", "apiKey", TEST_KEY), null, 204);
            var head = conversationPost(author, "/api/pipelines/blank_auto/ai/conversations", Map.of(
                    "createKey", System.currentTimeMillis() + ":" + UUID.randomUUID(), "draftETag", "\"1\""), 201);
            String path = "/api/pipelines/blank_auto/ai/conversations/" + head.get("id");
            var accepted = conversationPost(author, path + "/turns", conversationInput(head, "Select orders."), 202);
            device.sourceRequest("GET", path + "/turns/" + accepted.get("turnId") + "/attempts/"
                    + accepted.get("attemptId") + "/events", null, null, 200);
            head = conversationGet(device, path);
            var mutation = io.tapstate.control.restapi.BuilderFixtureWizard.candidate(original, proposal.get());
            String proposalId = (String) ((Map<?, ?>) head.get("proposal")).get("id");
            var proof = conversationPost(author, path + "/proposals/" + proposalId + ":review", Map.of(
                    "draft", mutation, "draftETag", head.get("draftETag"), "expectedVersion", head.get("version")), 200);
            try (var observation = runtime.observeManagedAuthorization(server, thread -> {
                boolean validating = StackWalker.getInstance().walk(frames -> frames.anyMatch(frame ->
                        frame.getClassName().equals("io.tapstate.control.core.ConversationReview")
                                && frame.getMethodName().equals("validate")));
                if (validating && armed.compareAndSet(true, false)) {
                    entered.countDown();
                    try { if (!release.await(15, java.util.concurrent.TimeUnit.SECONDS)) throw new AssertionError("save not released"); }
                    catch (InterruptedException ex) { Thread.currentThread().interrupt(); throw new AssertionError(ex); }
                }
            }, (thread, snapshot) -> {})) {
                String action = UUID.randomUUID().toString();
                armed.set(true);
                var saving = http.sendAsync(java.net.http.HttpRequest.newBuilder(server.baseUrl().resolve("/api/pipelines/blank_auto/draft"))
                        .timeout(java.time.Duration.ofSeconds(25)).header("Cookie", author.credential())
                        .header("Origin", server.baseUrl().toString()).header("Content-Type", "application/json")
                        .header("If-Match", (String) proof.get("draftETag")).header("X-AI-Review", (String) proof.get("reviewToken"))
                        .header("X-AI-Action-Key", action).PUT(java.net.http.HttpRequest.BodyPublishers.ofString(JsonWriter.write(mutation))).build(),
                        java.net.http.HttpResponse.BodyHandlers.ofString());
                assertThat(entered.await(10, java.util.concurrent.TimeUnit.SECONDS)).as("save reached proposal revalidation").isTrue();
                author.sourceRequest("POST", "/auth/logout", null, null, 204);
                release.countDown();
                assertThat(saving.get(15, java.util.concurrent.TimeUnit.SECONDS).statusCode()).isEqualTo(401);
                assertThat(conversationGet(device, "/api/pipelines/blank_auto/draft")).isEqualTo(original);
                assertThat(((Map<?, ?>) conversationGet(device, path).get("proposal")).get("status")).isEqualTo("pending");
                device.sourceRequest("GET", path + "/actions/" + action, null, null, 404);
            }
        } finally { release.countDown(); }
    }

    @Test
    void logoutBeforeSynchronousDeliveryOrDeletePreservesPrivateHistory() throws Exception {
        try (var storage = PreparedNativeStore.createCloud(); var runtime = new AtlasRuntime(storage);
                var server = runtime.launch(Tiers.IN_PROCESS, java.util.List.of(BuilderCommandMeasurements.SOURCE));
                var configuration = io.tapstate.adapters.mongostore.MongoConfigurationDomain.open(
                        new io.tapstate.adapters.mongostore.MongoConnectionSettings(storage.configurationUri(), null,
                                java.time.Duration.ofSeconds(5)), storage.clusterId());
                var cache = io.tapstate.adapters.mongostore.MongoCacheDomain.connect(configuration.bindings().load().orElseThrow().cache(),
                        java.time.Duration.ofSeconds(5), "synchronous-revocation-models");
                var http = java.net.http.HttpClient.newHttpClient()) {
            var initial = runtime.control(server, true);
            seedDraft(configuration.artifacts(), cache.schemas(
                    configuration.bindings().cachePreparation().orElseThrow().businessScope(), () -> {}), initial);
            var device = cloudDevice(runtime, server);
            var softly = new org.assertj.core.api.SoftAssertions();
            for (String operation : java.util.List.of("detail", "delete")) {
                var author = cloudDevice(runtime, server);
                String title = "PrivateSyncRevocationSentinel";
                var head = conversationPost(author, "/api/pipelines/blank_auto/ai/conversations", Map.of(
                        "createKey", System.currentTimeMillis() + ":" + UUID.randomUUID(), "draftETag", "\"1\"", "title", title), 201);
                String path = "/api/pipelines/blank_auto/ai/conversations/" + head.get("id");
                var entered = new java.util.concurrent.CountDownLatch(1);
                var release = new java.util.concurrent.CountDownLatch(1);
                var checks = new java.util.concurrent.atomic.AtomicInteger();
                try (var observation = runtime.observeManagedAuthorization(server, thread -> {
                    boolean selected = StackWalker.getInstance().walk(frames -> frames.anyMatch(frame ->
                            frame.getClassName().equals("io.tapstate.control.core.ConversationHistory")
                                    && frame.getMethodName().equals(operation)));
                    if (selected && checks.incrementAndGet() == 2) {
                        entered.countDown();
                        try { if (!release.await(15, java.util.concurrent.TimeUnit.SECONDS)) throw new AssertionError("request not released"); }
                        catch (InterruptedException ex) { Thread.currentThread().interrupt(); throw new AssertionError(ex); }
                    }
                }, (thread, snapshot) -> {})) {
                    var builder = java.net.http.HttpRequest.newBuilder(server.baseUrl().resolve(path))
                            .timeout(java.time.Duration.ofSeconds(25)).header("Cookie", author.credential())
                            .header("Origin", server.baseUrl().toString());
                    if (operation.equals("delete")) builder.header("If-Match", "\"" + head.get("version") + "\"").DELETE();
                    else builder.GET();
                    var response = http.sendAsync(builder.build(), java.net.http.HttpResponse.BodyHandlers.ofString());
                    try {
                        assertThat(entered.await(10, java.util.concurrent.TimeUnit.SECONDS))
                                .as("%s reached its final authority check", operation).isTrue();
                        author.sourceRequest("POST", "/auth/logout", null, null, 204);
                        release.countDown();
                        var received = response.get(15, java.util.concurrent.TimeUnit.SECONDS);
                        var commands = runtime.builderMeasurements(server).commands(received);
                        softly.assertThat(commands.getOrDefault("cloud_sessions.find", 0L))
                                .as("bounded retained session reads for %s", operation).isLessThanOrEqualTo(3L);
                        softly.assertThat(received.statusCode()).as("revoked %s refused", operation).isEqualTo(401);
                        softly.assertThat(received.body()).as("revoked %s discloses no title", operation).doesNotContain(title);
                        var preserved = device.sourceResponse("GET", path, null, null);
                        softly.assertThat(preserved.statusCode()).as("%s preserves the conversation", operation).isEqualTo(200);
                        softly.assertThat(preserved.body()).contains(title);
                    } finally { release.countDown(); }
                }
            }
            softly.assertAll();
        }
    }

    private static ControlPlane cloudDevice(AtlasRuntime runtime, ServerHandle server) {
        var device = new ControlPlane(server.baseUrl());
        device.exchangeCloudCode(runtime.issueExchangeCode(server));
        return device;
    }

    private static void assertConversationDenied(ControlPlane caller, String path, String attempt,
            Map<String, Object> accepted) {
        for (String target : java.util.List.of(path, path + "/messages", attempt, attempt + "/events",
                path + "/actions/foreign-action")) {
            assertThat(caller.sourceRequest("GET", target, null, null, 404).body())
                    .doesNotContain("Private", "First private question.", "Second independent question.");
        }
        var action = Map.of("actionKey", UUID.randomUUID().toString(), "expectedVersion", 1,
                "expectedAttempt", accepted.get("attemptId"));
        for (String operation : java.util.List.of(":retry", ":stop")) {
            caller.sourceRequest("POST", path + "/turns/" + accepted.get("turnId") + operation, action, null, 404);
        }
        caller.sourceRequest("PATCH", path, Map.of("title", "Forbidden rename"), "\"1\"", 404);
        caller.sourceRequest("DELETE", path, null, "\"1\"", 404);
    }

    private static Map<String, Object> conversationInput(Map<String, Object> head, String text) {
        return Map.of("clientTurnId", UUID.randomUUID().toString(), "expectedVersion", head.get("version"),
                "branchId", head.get("branchId"), "revision", head.get("draftRevision"),
                "draftETag", head.get("draftETag"), "capability", "pipeline-assist", "text", text);
    }

    private static Map<String, Object> conversationGet(ControlPlane api, String path) {
        return object(api.sourceRequest("GET", path, null, null, 200).body());
    }

    private static Map<String, Object> conversationPost(ControlPlane api, String path, Map<String, ?> body, int status) {
        return object(api.sourceRequest("POST", path, body, null, status).body());
    }
}
