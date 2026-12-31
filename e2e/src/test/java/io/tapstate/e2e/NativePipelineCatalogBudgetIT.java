package io.tapstate.e2e;

import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.TableRef;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.testsupport.RequiresDocker;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.filter.OncePerRequestFilter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@RequiresDocker
class NativePipelineCatalogBudgetIT {
    private static final ConcurrentLinkedQueue<Map<String, Object>> READINGS = new ConcurrentLinkedQueue<>();
    @TempDir Path directory;

    @Test void checkingADraftKeepsItsReadBudgetWhenUnrelatedDefinitionsGrow() throws Exception {
        READINGS.clear();
        String pipeline = "configuration_budget";
        String path = "/api/pipelines/" + pipeline + "/draft:preview";
        var graph = Map.of("nodes", List.of(
                        Map.of("id", "input", "type", "source", "sourceId", "budget_source", "table", "orders"),
                        Map.of("id", "expanded", "type", "unwind",
                                "config", Map.of("path", "items", "includeArrayIndex", "ordinal")),
                        Map.of("id", "output", "type", "target", "sourceId", "budget_target", "table", "orders",
                                "config", Map.of("writeMode", "append"))),
                "edges", List.of(Map.of("id", "a", "source", "input", "target", "expanded"),
                        Map.of("id", "b", "source", "expanded", "target", "output")),
                "viewport", Map.of("x", 0, "y", 0, "zoom", 1));
        var draft = Map.of("pipelineId", pipeline, "mode", "dag", "name", pipeline, "graph", graph);
        try (var storage = PreparedNativeStore.create();
             var server = InProcessServer.startPrepared(storage,
                     List.of("--spring.main.sources=" + ProbeConfiguration.class.getName()))) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    java.nio.file.Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            var parser = new DslParser();
            try (var configuration = MongoConfigurationDomain.openExisting(
                    new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5)))) {
                configuration.artifacts().saveAll(List.of(
                        parser.parse(Workspaces.cdcSourceYaml("budget_source", directory.resolve("source"))),
                        parser.parse(Workspaces.targetYaml("budget_target", directory.resolve("target"))),
                        // Keep the native readiness gate on its populated-configuration path in both requests.
                        parser.parse(Workspaces.pipelineYaml("unrelated_check_seed", "budget_source", "budget_target", "orders"))));
            }
            control.createPipelineDraft(pipeline, draft);
            READINGS.clear();
            var savedRequest = Map.<String, Object>of("revision", 1, "configurationCheck", true);
            var before = control.sourceRequest("POST", path, savedRequest, null, 200);
            var baseline = configurationCheckBudget(storage, requestReading());
            assertThat(before.body()).contains("TS0010025");

            var unrelated = IntStream.range(0, 200).mapToObj(index -> parser.parse(
                    Workspaces.pipelineYaml("unrelated_check_" + index, "budget_source", "budget_target", "orders")))
                    .toList();
            try (var configuration = MongoConfigurationDomain.openExisting(
                    new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5)))) {
                configuration.artifacts().saveAll(unrelated);
            }
            try (var client = com.mongodb.client.MongoClients.create(storage.configurationUri())) {
                var config = client.getDatabase(storage.configurationDatabase());
                config.runCommand(new org.bson.Document("profile", 2));
                try {
                    var after = control.sourceRequest("POST", path, savedRequest, null, 200);
                    assertThat(JsonReader.parse(after.body())).isEqualTo(JsonReader.parse(before.body()));
                    assertThat(configurationCheckBudget(storage, requestReading())).isEqualTo(baseline);
                    var transientCheck = control.sourceRequest("POST", path,
                            Map.of("revision", 1, "configurationCheck", true, "candidate", draft), null, 200);
                    assertThat(transientCheck.body()).contains("TS0010025");
                    assertThat(configurationCheckBudget(storage, requestReading())).isEqualTo(baseline);
                } finally {
                    config.runCommand(new org.bson.Document("profile", 0));
                }
                assertNoUnrelatedPipelineReads(config);
            }
        } finally {
            READINGS.clear();
        }
    }

    private static void assertNoUnrelatedPipelineReads(com.mongodb.client.MongoDatabase config) {
        // The checked draft is unpublished. Every Pipeline document in this fixture is unrelated.
        var pipelines = SystemCollections.PIPELINES.on(config).getNamespace();
        var reads = config.getCollection("system.profile").find(new org.bson.Document("ns", pipelines.getFullName())
                .append("command.autocommit", false)).into(new ArrayList<>());
        assertThat(reads).filteredOn(read -> read.get("command", org.bson.Document.class).containsKey("aggregate"))
                .as("inventory lookups for the saved draft and the transient candidate").hasSize(2);
        assertThat(reads).allSatisfy(read -> {
            assertThat(read.get("docsExamined", Number.class).longValue()).isZero();
            assertThat(read.get("nreturned", Number.class).longValue()).isZero();
        });
    }

    private static List<String> configurationCheckBudget(PreparedNativeStore storage, Map<String, Object> reading) {
        assertThat(reading).containsEntry("pending_commands", 0).containsEntry("grouped_as_other", 0);
        @SuppressWarnings("unchecked")
        var groups = (List<Map<String, Object>>) reading.get("mongo_groups");
        assertThat(groups).isNotEmpty().allSatisfy(group -> {
            if (storage.cacheDatabase().equals(group.get("database"))) {
                // The native HTTP readiness gates attest the CACHE identity and schema.
                assertThat(group.get("collection")).isIn(SystemCollections.CACHE_IDENTITY.collectionName(),
                        SystemCollections.CACHE_SCHEMA_MIGRATIONS.collectionName());
                assertThat(group).containsEntry("command", "find");
            }
            assertThat(group.get("command")).isNotIn("insert", "update", "delete", "findAndModify", "bulkWrite");
            assertThat(((Number) group.get("failures")).longValue()).isZero();
        });
        printReading(storage, "draft-configuration", 0, reading);
        return groups.stream().map(group -> group.get("database") + "/" + group.get("collection") + "/"
                + group.get("command") + "=" + group.get("started")).sorted().toList();
    }

    @Test void aMixedCatalogPageDoesNotAddConfigurationCursorCommands(@TempDir Path directory) throws Exception {
        READINGS.clear();
        try (var storage = PreparedNativeStore.create();
             var server = InProcessServer.startPrepared(storage,
                     List.of("--spring.main.sources=" + ProbeConfiguration.class.getName()))) {
            var running = RunningPipeline.started(server, directory, storage);
            running.stopAndSettle(false);
            var control = running.control();
            assertThat(control.pipelineStatus(running.pipelineId())).containsEntry("stopState", "RETAINED");

            long started = System.nanoTime();
            var detail = control.sourceResponse("GET", "/api/pipelines/" + running.pipelineId(), null, null);
            double detailMillis = (System.nanoTime() - started) / 1_000_000.0;
            assertThat(detail.statusCode()).isEqualTo(200);
            assertThat(((Map<?, ?>) JsonReader.parse(detail.body())).get("outputTargets")).isNotNull();
            var detailReading = requestReading();
            printReading(storage, "detail", detailMillis, detailReading);
            var emptyKinds = List.of(SystemCollections.TRANSFORM_DEFINITIONS.collectionName(),
                    SystemCollections.VIEW_DEFINITIONS.collectionName(), SystemCollections.SERVE_DEFINITIONS.collectionName());
            assertThat(((List<?>) detailReading.get("mongo_groups")).stream().map(group -> (Map<?, ?>) group)
                    .filter(group -> storage.configurationDatabase().equals(group.get("database")))
                    .filter(group -> emptyKinds.contains(group.get("collection")))
                    .mapToLong(group -> ((Number) group.get("started")).longValue()).sum())
                    .as("detail output resolution must not issue separate commands to empty authoring kinds").isZero();

            seedUnpreparedPipelines(storage, running);

            started = System.nanoTime();
            var unpreparedIds = control.pipelineCatalogIds(1);
            double unpreparedMillis = (System.nanoTime() - started) / 1_000_000.0;
            assertThat(unpreparedIds).hasSize(200).startsWith("unprepared_000").endsWith("unprepared_199");
            long unpreparedGetMores = configurationGetMores(storage, "unprepared-page", unpreparedMillis);
            started = System.nanoTime();
            var mixedIds = control.pipelineCatalogIds();
            double mixedMillis = (System.nanoTime() - started) / 1_000_000.0;
            assertThat(mixedIds).hasSize(200).startsWith(running.pipelineId()).endsWith("unprepared_198");
            long mixedGetMores = configurationGetMores(storage, "mixed-page", mixedMillis);
            System.out.printf("CATALOG_CONFIG_GET_MORE unprepared=%d mixed=%d%n", unpreparedGetMores, mixedGetMores);
            assertThat(unpreparedGetMores).isPositive();
            assertThat(mixedGetMores).as("CONFIG getMore commands for one prepared and 199 unprepared pipelines")
                    .isEqualTo(unpreparedGetMores);
        } finally {
            READINGS.clear();
        }
    }

    @Test void firstJoinExportSurvivesAnUnrelatedPipelineSave() throws Exception {
        var keys = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        try (var storage = PreparedNativeStore.create();
             var server = startJoinServer(storage, keys);
             var configuration = MongoConfigurationDomain.openExisting(
                     new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5)));
             var client = com.mongodb.client.MongoClients.create(storage.cacheUri())) {
            var control = prepareJoin(storage, server);
            var other = new DslParser().parse(Workspaces.pipelineYaml("other", "src", "target", "orders"));
            // Settle the Source's own CONFIG write so the unrelated save is the only change in flight.
            var preparations = SystemCollections.CAPTURE_PREPARATIONS.on(client.getDatabase(storage.configurationDatabase()));
            Await.until("saved Source log preparation", () -> preparations.countDocuments() == 1,
                    () -> "preparations=" + preparations.countDocuments());
            long revision = configuration.configurationRevision();
            // The specification vocabulary cannot schedule a CONFIG write inside a statement request.
            Runnable save = () -> configuration.artifacts().saveAll(List.of(other));
            try (var ignored = server.afterStartInventory("join_resume", () ->
                    java.util.concurrent.CompletableFuture.runAsync(save).join())) {
                var response = control.sourceResponse("POST", "/api/pipelines/join_resume:request-join-target",
                        joinRequest(), null);
                assertThat(configuration.configurationRevision()).isEqualTo(revision + 1);
                assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
                var statement = (String) ((Map<?, ?>) JsonReader.parse(response.body())).get("statement");
                assertThat(statement).contains("orders-only", "dedicated");
                checkJoinBudget(storage, "export-during-save", 2);
            }
            var cache = client.getDatabase(storage.cacheDatabase());
            assertThat(SystemCollections.CACHE_JOIN_TARGET_OWNERS.on(cache).countDocuments()).isOne();
            assertThat(SystemCollections.CACHE_JOIN_PROGRESS.on(cache).countDocuments()).isZero();
        } finally {
            READINGS.clear();
        }
    }

    private static InProcessServer startJoinServer(PreparedNativeStore storage, java.security.KeyPair keys)
            throws Exception {
        return InProcessServer.startPrepared(storage, List.of(
                "--spring.main.sources=" + ProbeConfiguration.class.getName(),
                "--tapstate.join.target-public-key=" + java.util.Base64.getEncoder().encodeToString(keys.getPublic().getEncoded())));
    }

    private ControlPlane prepareJoin(PreparedNativeStore storage, InProcessServer server) throws Exception {
        var source = java.nio.file.Files.createDirectory(directory.resolve("source"));
        var target = java.nio.file.Files.createDirectory(directory.resolve("target"));
        FileEndpoints.replaceTable(source.resolve("orders.csv"), "id,seq\n10,1\n11,1\n");
        FileEndpoints.replaceTable(source.resolve("customers.csv"), "id,seq\n1,7\n");
        var control = new ControlPlane(server.baseUrl());
        storage.loginAndAwaitBusiness(control);
        control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                java.nio.file.Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
        control.apply(AJoinResumesAfterItsTargetConfirmsIT.workspace(source, target));
        control.discoverSchema("src", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
        READINGS.clear();
        return control;
    }

    private static Map<String, Object> joinRequest() {
        return Map.of("step", "joined", "node", "out", "destination", "server/database/orders",
                "principal", "orders-only", "allocation", "dedicated",
                "expiresAt", java.time.Instant.now().plusSeconds(180).getEpochSecond());
    }

    @Test void stoppedJoinExchangesAnOfflineReceiptWithoutStartingOrReadingOtherPipelines()
            throws Exception {
        READINGS.clear();
        var keys = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var base64 = java.util.Base64.getEncoder();
        var target = directory.resolve("target");
        try (var storage = PreparedNativeStore.create();
             var server = startJoinServer(storage, keys);
             var client = com.mongodb.client.MongoClients.create(storage.cacheUri())) {
            var control = prepareJoin(storage, server);
            var base = "/api/pipelines/join_resume:";
            var request = joinRequest();
            var response = control.sourceResponse("POST", base + "request-join-target", request, null);
            assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
            checkJoinBudget(storage, "export", 2);
            var statement = (String) ((Map<?, ?>) JsonReader.parse(response.body())).get("statement");
            assertThat(statement).contains("orders-only", "dedicated").doesNotContain(target.toString());
            var owners = SystemCollections.CACHE_JOIN_TARGET_OWNERS.on(client.getDatabase(storage.cacheDatabase()));
            var saved = owners.find().first().get("run", org.bson.Document.class).get("scope", org.bson.Document.class);
            var scope = new io.tapstate.spi.store.PipelineIntentScope(saved.getString("clusterId"),
                    saved.getLong("bindingVersion"), saved.getString("cacheIncarnation"), saved.getString("pipelineId"),
                    saved.getLong("stateGeneration"));
            var repeated = server.duringLocalPass(scope,
                    () -> control.sourceResponse("POST", base + "request-join-target", request, null));
            assertThat(repeated.statusCode()).as(repeated.body()).isEqualTo(200);
            assertThat(repeated.body()).isEqualTo(response.body());
            checkJoinBudget(storage, "re-export", 1);
            var signing = java.security.Signature.getInstance("Ed25519");
            signing.initSign(keys.getPrivate());
            signing.update(statement.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            var receipt = new java.util.HashMap<String, Object>(request);
            receipt.remove("allocation");
            receipt.remove("expiresAt");
            receipt.put("signature", base64.encodeToString(new byte[64]));
            var refused = control.sourceResponse("POST", base + "submit-join-receipt", receipt, null);
            assertThat(refused.statusCode()).as(refused.body()).isEqualTo(409);
            assertThat(refused.body()).contains("TS0480071");
            checkJoinBudget(storage, "reject", 1);
            assertThat(owners.find().first().get("application", org.bson.Document.class)).doesNotContainKey("signature");
            var signature = signing.sign();
            receipt.put("signature", base64.encodeToString(signature));
            var accepted = server.duringLocalPass(scope,
                    () -> control.sourceResponse("POST", base + "submit-join-receipt", receipt, null));
            assertThat(accepted.statusCode()).as(accepted.body()).isEqualTo(204);
            checkJoinBudget(storage, "submit", 2);
            var stored = owners.find().first();
            assertThat(stored).doesNotContainKey("writer");
            assertThat(stored.get("application", org.bson.Document.class).get("signature", org.bson.types.Binary.class)
                    .getData()).isEqualTo(signature);
            var cache = client.getDatabase(storage.cacheDatabase());
            assertThat(SystemCollections.CACHE_JOIN_PROGRESS.on(cache).countDocuments()).isZero();

            // The independent catalog scan lists owner indexes. Keep every command in the request window.
            server.betweenStorageInspections(() -> checkStoppedJoin(storage, control, cache, stored, saved));
            retireExpiredJoin(storage, control, cache, stored, request, receipt, signing);
        } finally {
            READINGS.clear();
        }
    }

    private static void checkStoppedJoin(PreparedNativeStore storage, ControlPlane control,
            com.mongodb.client.MongoDatabase cache, org.bson.Document stored, org.bson.Document saved) {
        var owners = SystemCollections.CACHE_JOIN_TARGET_OWNERS.on(cache);
        // A check runs on a virtual thread outside the HTTP thread's diagnostics.
        // Observe this fixture's isolated owner collection on the server as well.
        var profile = cache.getCollection("system.profile");
        profile(cache, () -> {
            var report = control.startChecks("join_resume");
            assertThat(report.get("outcome")).isEqualTo("BLOCKED");
            assertThat(report.get("findings").toString()).contains("join-target-identity", "TS0060003");
            var check = requestReading();
            printReading(storage, "join-check", Double.NaN, check);
            assertThat(((Number) ((Map<?, ?>) check.get("mongo")).get("started")).longValue())
                    .isLessThanOrEqualTo(256);
        });
        var commands = profile.find(new org.bson.Document("ns", owners.getNamespace().getFullName()))
                .into(new java.util.ArrayList<>());
        assertThat(commands).singleElement().satisfies(command -> {
            assertThat(command.getString("op")).isEqualTo("query");
            assertThat(command.get("command", org.bson.Document.class).get("filter", org.bson.Document.class))
                    .containsEntry("run.scope", saved).containsEntry("run.step", "joined");
            assertThat(command.get("docsExamined", Number.class).longValue()).isOne();
        });
        assertThat(owners.find().first()).isEqualTo(stored);
    }

    private static void profile(com.mongodb.client.MongoDatabase cache, Runnable request) {
        try {
            cache.runCommand(new org.bson.Document("profile", 2));
            request.run();
        } finally {
            // The HTTP client restores the interrupt flag, which would also cancel the MongoDB command.
            boolean interrupted = Thread.interrupted();
            try {
                cache.runCommand(new org.bson.Document("profile", 0));
            } finally {
                if (interrupted) Thread.currentThread().interrupt();
            }
        }
    }

    @Test void inspectionReportsTheOriginalFailure() {
        try (var timer = new ScheduledThreadPoolExecutor(1)) {
            var refusal = new IllegalStateException("refused inspection");
            assertThatThrownBy(() -> InProcessServer.betweenStorageInspections(timer, Duration.ofSeconds(5),
                    () -> { throw refusal; })).isSameAs(refusal).hasNoSuppressedExceptions();
        }
    }

    @Test void timedOutInspectionRetainsCleanupFailure() {
        try (var timer = new ScheduledThreadPoolExecutor(1)) {
            var held = new CountDownLatch(1);
            var cleanup = new IllegalStateException("profile reset failed");
            try {
                assertThatThrownBy(() -> InProcessServer.betweenStorageInspections(timer, Duration.ofSeconds(1),
                        () -> {
                            try {
                                held.await();
                            } catch (InterruptedException cancelled) {
                                Thread.currentThread().interrupt();
                            }
                            throw cleanup;
                        })).isInstanceOf(TimeoutException.class)
                        .satisfies(timeout -> assertThat(timeout.getSuppressed()).containsExactly(cleanup));
            } finally {
                held.countDown();
            }
        }
    }

    @Test void timedOutInspectionRestoresProfiling() throws Exception {
        try (var storage = PreparedNativeStore.create();
             var client = com.mongodb.client.MongoClients.create(storage.cacheUri());
             var timer = new ScheduledThreadPoolExecutor(1)) {
            var cache = client.getDatabase(storage.cacheDatabase());
            var status = new org.bson.Document("profile", -1);
            assertThat(cache.runCommand(status).getInteger("was")).isZero();
            var held = new CountDownLatch(1);
            var interrupted = new AtomicBoolean();
            try {
                assertThatThrownBy(() -> InProcessServer.betweenStorageInspections(timer, Duration.ofSeconds(2),
                        () -> profile(cache, () -> {
                            try {
                                held.await();
                            } catch (InterruptedException cancelled) {
                                interrupted.set(true);
                                Thread.currentThread().interrupt();
                            }
                        }))).isInstanceOf(TimeoutException.class).hasNoSuppressedExceptions();
                assertThat(cache.runCommand(status).getInteger("was")).isZero();
                assertThat(interrupted).isTrue();
                timer.submit(() -> {}).get(5, TimeUnit.SECONDS);
            } finally {
                held.countDown();
            }
        }
    }

    private static void retireExpiredJoin(PreparedNativeStore storage, ControlPlane control,
            com.mongodb.client.MongoDatabase cache, org.bson.Document stored, Map<String, Object> request,
            Map<String, Object> receipt, java.security.Signature signing) throws Exception {
        var owners = SystemCollections.CACHE_JOIN_TARGET_OWNERS.on(cache);
        var base = "/api/pipelines/join_resume:";
        var base64 = java.util.Base64.getEncoder();
        // Expire only the unconsumed fixture application. No writer was admitted.
        var id = new org.bson.Document("_id", stored.get("_id"));
        assertThat(owners.updateOne(id, new org.bson.Document("$set",
                new org.bson.Document("application.until", 1L))).getModifiedCount()).isOne();
        var withdraw = new java.util.HashMap<String, Object>(request);
        withdraw.put("retire", true);
        var exported = control.sourceResponse("POST", base + "request-join-target", withdraw, null);
        assertThat(exported.statusCode()).as(exported.body()).isEqualTo(200);
        checkJoinBudget(storage, "retire-export", 2);
        var retirement = (String) ((Map<?, ?>) JsonReader.parse(exported.body())).get("statement");
        assertThat(retirement).contains("join-retire-drained-v1");
        receipt.put("retire", true);
        var wrong = control.sourceResponse("POST", base + "submit-join-receipt", receipt, null);
        assertThat(wrong.statusCode()).isEqualTo(409);
        assertThat(wrong.body()).contains("TS0480071");
        checkJoinBudget(storage, "retire-reject", 1);
        signing.update(retirement.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        receipt.put("signature", base64.encodeToString(signing.sign()));
        var withdrawn = control.sourceResponse("POST", base + "submit-join-receipt", receipt, null);
        assertThat(withdrawn.statusCode()).as(withdrawn.body()).isEqualTo(204);
        checkJoinBudget(storage, "retire-submit", 2);
        assertThat(owners.find(id).first().get("application", org.bson.Document.class)).containsKey("withdrawnAt");
        assertThat(SystemCollections.CACHE_JOIN_PROGRESS.on(cache).countDocuments()).isZero();
    }

    @Test void artifactListStaysConstantCommandsAcrossDistinctSources() throws Exception {
        READINGS.clear();
        try (var storage = PreparedNativeStore.create();
             var server = InProcessServer.startPrepared(storage,
                     List.of("--spring.main.sources=" + ProbeConfiguration.class.getName()))) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            seedDistinctSourcePipelines(storage, directory, 10);

            var singleResponse = control.sourceResponse("GET", "/api/pipelines:artifacts?limit=1&offset=0", null, null);
            assertThat(singleResponse.statusCode()).isEqualTo(200);
            var singleReading = requestReading();
            printReading(storage, "artifacts-limit-1", 0.0, singleReading);

            long started = System.nanoTime();
            var pageResponse = control.sourceResponse("GET", "/api/pipelines:artifacts?limit=10&offset=0", null, null);
            double pageMillis = (System.nanoTime() - started) / 1_000_000.0;
            assertThat(pageResponse.statusCode()).isEqualTo(200);
            var pageReading = requestReading();
            printReading(storage, "artifacts-limit-10", pageMillis, pageReading);

            @SuppressWarnings("unchecked")
            var body = (Map<String, Object>) JsonReader.parse(pageResponse.body());
            @SuppressWarnings("unchecked")
            var items = (List<Map<String, Object>>) body.get("items");
            assertThat(items).hasSize(10);
            for (int index = 0; index < 10; index++) {
                String expectedTable = String.format(Locale.ROOT, "orders_%02d", index);
                @SuppressWarnings("unchecked")
                var outputTargets = (Map<String, Object>) items.get(index).get("outputTargets");
                @SuppressWarnings("unchecked")
                var outputs = (List<Map<String, Object>>) outputTargets.get("outputs");
                assertThat(outputs).extracting(target -> target.get("table")).containsExactly(expectedTable);
            }

            long singleCommands = ((Number) ((Map<?, ?>) singleReading.get("mongo")).get("started")).longValue();
            long pageCommands = ((Number) ((Map<?, ?>) pageReading.get("mongo")).get("started")).longValue();
            long singleSourceCommands = collectionCommands(singleReading, storage.configurationDatabase(),
                    SystemCollections.SOURCES.collectionName());
            long sourceCommands = collectionCommands(pageReading, storage.configurationDatabase(),
                    SystemCollections.SOURCES.collectionName());
            long schemaCommands = collectionCommands(pageReading, storage.cacheDatabase(),
                    SystemCollections.SOURCE_SCHEMAS.collectionName());
            assertThat(sourceCommands).as("CONFIG sources commands must stay constant across 10 distinct sources")
                    .isLessThanOrEqualTo(singleSourceCommands).isLessThanOrEqualTo(4L);
            for (var emptyCollection : List.of(SystemCollections.TRANSFORM_DEFINITIONS,
                    SystemCollections.VIEW_DEFINITIONS, SystemCollections.SERVE_DEFINITIONS)) {
                assertThat(collectionCommands(singleReading, storage.configurationDatabase(),
                        emptyCollection.collectionName())).isZero();
                assertThat(collectionCommands(pageReading, storage.configurationDatabase(),
                        emptyCollection.collectionName())).isZero();
            }
            assertThat(schemaCommands).as("CACHE source_schemas commands across 10 distinct sources").isLessThanOrEqualTo(2L);
            assertThat(pageCommands - singleCommands)
                    .as("total MongoDB commands must stay O(1) across 10 distinct sources (limit=1:%d, limit=10:%d)",
                            singleCommands, pageCommands)
                    .isLessThanOrEqualTo(2L);
        } finally {
            READINGS.clear();
        }
    }

    private static void checkJoinBudget(PreparedNativeStore storage, String label, int expected) {
        var reading = requestReading();
        printReading(storage, label, Double.NaN, reading);
        var groups = ((List<?>) reading.get("mongo_groups")).stream().map(group -> (Map<?, ?>) group).toList();
        assertThat(groups.stream().filter(group -> "audit".equals(group.get("collection"))
                && "insert".equals(group.get("command"))).mapToLong(group -> ((Number) group.get("started")).longValue()).sum()).isOne();
        assertThat(groups.stream().filter(group -> "join_target_owners".equals(group.get("collection")))
                .mapToLong(group -> ((Number) group.get("started")).longValue()).sum()).isEqualTo(expected);
        long heads = groups.stream().filter(group -> "join_progress".equals(group.get("collection")))
                .mapToLong(group -> ((Number) group.get("started")).longValue()).sum();
        assertThat(heads).isEqualTo(label.equals("retire-export") || label.equals("retire-submit") ? 1L : 0L);
        assertThat(((Number) ((Map<?, ?>) reading.get("mongo")).get("started")).longValue()).isLessThanOrEqualTo(256);
    }

    private static void seedDistinctSourcePipelines(PreparedNativeStore storage, Path directory, int count) {
        var parser = new DslParser();
        var resources = new ArrayList<io.tapstate.core.model.Resource>();
        resources.add(parser.parse(Workspaces.targetYaml("distinct_dst", directory.resolve("dst"))));
        for (int index = 0; index < count; index++) {
            String srcId = String.format(Locale.ROOT, "distinct_src_%02d", index);
            String pipeId = String.format(Locale.ROOT, "distinct_pipe_%02d", index);
            resources.add(new SourceResource(srcId, null, E2eConnectorJar.CONNECTOR_ID,
                    Map.of("uri", directory.resolve(srcId).toString()), null,
                    List.of(TableRef.regex("orders_.*")), null, null));
            resources.add(parser.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: %s
                    source: %s
                    settings: { read_mode: snapshot_only }
                    serve:
                      from: %s
                      sync:
                        - { id: sink, source: distinct_dst }
                    """.formatted(pipeId, srcId, srcId)));
        }
        try (var configuration = MongoConfigurationDomain.openExisting(
                new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5)));
             var cache = MongoCacheDomain.connect(configuration.bindings().load().orElseThrow().cache(),
                     Duration.ofSeconds(5), "catalog-budget-distinct-sources")) {
            configuration.artifacts().saveAll(resources);
            var schemas = cache.schemas(configuration.bindings().cachePreparation().orElseThrow().businessScope(), () -> {});
            for (int index = 0; index < count; index++) {
                String srcId = String.format(Locale.ROOT, "distinct_src_%02d", index);
                String tableName = String.format(Locale.ROOT, "orders_%02d", index);
                var table = new SourceTable(tableName,
                        List.of(new SourceField("id", "int", TapstateType.INT64)), List.of("id"), List.of());
                schemas.save(new DiscoveredSourceModel(srcId, E2eConnectorJar.CONNECTOR_ID, 0L,
                        new SourceModel(List.of(table))));
            }
        }
    }

    private static long collectionCommands(Map<String, Object> reading, String database, String collection) {
        return ((List<?>) reading.get("mongo_groups")).stream().map(group -> (Map<?, ?>) group)
                .filter(group -> database.equals(group.get("database")))
                .filter(group -> collection.equals(group.get("collection")))
                .mapToLong(group -> ((Number) group.get("started")).longValue()).sum();
    }

    private static void seedUnpreparedPipelines(PreparedNativeStore storage, RunningPipeline running) {
        var parser = new DslParser();
        var definitions = IntStream.range(0, 200)
                .mapToObj(index -> String.format(Locale.ROOT, "unprepared_%03d", index))
                .map(id -> parser.parse(Workspaces.pipelineYaml(id, running.sourceId(), running.targetId(), "orders")))
                .toList();
        try (var configuration = MongoConfigurationDomain.openExisting(
                new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5)))) {
            configuration.artifacts().saveAll(definitions);
        }
    }

    private static long configurationGetMores(PreparedNativeStore storage, String label, double elapsedMillis) {
        var reading = requestReading();
        printReading(storage, label, elapsedMillis, reading);
        return ((List<?>) reading.get("mongo_groups")).stream().map(group -> (Map<?, ?>) group)
                .filter(group -> storage.configurationDatabase().equals(group.get("database")))
                .filter(group -> "getMore".equalsIgnoreCase((String) group.get("command")))
                .mapToLong(group -> ((Number) group.get("started")).longValue()).sum();
    }

    private static void printReading(PreparedNativeStore storage, String label, double elapsedMillis,
            Map<String, Object> reading) {
        var groups = ((List<?>) reading.get("mongo_groups")).stream().map(group -> (Map<?, ?>) group)
                .map(group -> {
                    String database = "other";
                    if (storage.configurationDatabase().equals(group.get("database"))) database = "config";
                    else if (storage.cacheDatabase().equals(group.get("database"))) database = "cache";
                    else if ("admin".equals(group.get("database"))) database = "admin";
                    return database + "/" + group.get("collection") + "/" + group.get("command") + "=" + group.get("started");
                }).sorted().toList();
        System.out.printf(Locale.ROOT, "PIPELINE_HTTP_BUDGET endpoint=%s elapsed_ms=%.1f mongo_commands=%s groups=%s%n",
                label, elapsedMillis, ((Map<?, ?>) reading.get("mongo")).get("started"), groups);
    }

    private static Map<String, Object> requestReading() {
        var reading = Await.answered("the Pipeline HTTP request's Mongo receipt",
                Duration.ofSeconds(5), () -> Optional.ofNullable(READINGS.poll()));
        assertThat(reading).containsEntry("complete", true);
        return reading;
    }

    @Configuration(proxyBeanMethods = false)
    public static class ProbeConfiguration {
        @Bean FilterRegistrationBean<OncePerRequestFilter> nativeCatalogCommandProbe() {
            var registration = new FilterRegistrationBean<OncePerRequestFilter>();
            registration.setOrder(Integer.MIN_VALUE);
            registration.setFilter(new OncePerRequestFilter() {
                @Override protected boolean shouldNotFilter(HttpServletRequest request) {
                    String path = request.getRequestURI();
                    if ("POST".equals(request.getMethod())
                            && "/api/pipelines/configuration_budget/draft:preview".equals(path)) return false;
                    if ("POST".equals(request.getMethod()) && path.startsWith("/api/pipelines/join_resume:")) return false;
                    if ("GET".equals(request.getMethod()) && path.equals("/api/pipelines/join_resume/start-checks")) return false;
                    return !"GET".equals(request.getMethod())
                            || !("/api/pipelines".equals(path) || "/api/pipelines:artifacts".equals(path)
                                    || path.matches("/api/pipelines/[^/]+"));
                }

                @Override protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                        FilterChain chain) throws ServletException, IOException {
                    try (var scope = MongoHttpDiagnosticsScope.open()) {
                        try { chain.doFilter(request, response); }
                        finally { READINGS.add(scope.snapshot()); }
                    }
                }
            });
            return registration;
        }
    }
}
