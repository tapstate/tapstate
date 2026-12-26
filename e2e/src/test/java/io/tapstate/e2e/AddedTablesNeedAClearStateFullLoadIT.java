package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.MongoFindGate;
import io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.control.core.SourceError;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.PipelinePreparation;
import io.tapstate.spi.store.PipelineStateMapping;
import io.tapstate.spi.store.SrsConsumerId;
import io.tapstate.testsupport.RequiresDocker;
import jakarta.servlet.Filter;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;

/** Real lifecycle refusal and explicit full-load recovery; a retained run never silently gains a table. */
@RequiresDocker
class AddedTablesNeedAClearStateFullLoadIT {
    @TempDir
    Path temporary;

    private static final String SOURCE = "selection_source", TARGET = "selection_target", PIPELINE = "selection_pipeline";
    private static final String ORDERS = "orders", CUSTOMERS = "customers";
    private static final Duration BOUND = Duration.ofSeconds(90);

    @ParameterizedTest
    @CsvSource({"true, START", "true, RESUME", "false, START", "false, RESUME"})
    void retainedStartsRejectAddedTablesAndOnlyAnExplicitFullLoadAppliesThem(
            boolean shared, LifecycleVerb verb, @TempDir Path temporary) throws Exception {
        retainedStartsRejectAddedTablesAndOnlyAnExplicitFullLoadAppliesThem(shared, verb, temporary, false);
    }

    @Test
    void anOldStoppedObservationDoesNotCompleteTheNewClear(@TempDir Path temporary) throws Exception {
        retainedStartsRejectAddedTablesAndOnlyAnExplicitFullLoadAppliesThem(true, LifecycleVerb.START, temporary, true);
    }

    @Test
    void editingClearedSnapshotOnlyPipelineBeforeStartRebuildsAndDeliversWithoutFencingOrder(@TempDir Path temporary)
            throws Exception {
        renameTargetAfterClearedStop(temporary, true);
    }

    @Test
    void renamingOnlyOneTargetTableAfterClearedStopRebuildsAndDelivers(@TempDir Path temporary)
            throws Exception {
        renameTargetAfterClearedStop(temporary, false);
    }

    private static void renameTargetAfterClearedStop(Path temporary, boolean removeSecondSource) throws Exception {
        Path sourceOne = Files.createDirectory(temporary.resolve("source_one"));
        Path sourceTwo = Files.createDirectory(temporary.resolve("source_two"));
        Path target = Files.createDirectory(temporary.resolve("target"));
        FileEndpoints.replaceTable(sourceOne.resolve(ORDERS + ".csv"), "id,priority\n1,from-one\n");
        FileEndpoints.replaceTable(sourceTwo.resolve(CUSTOMERS + ".csv"), "id,priority\n1,from-two\n");
        byte[] connector = CdcRecoveryFixture.connectorJar(E2eConnectorJar.buildInto(
                Files.createDirectory(temporary.resolve("connectors"))));
        String secondSource = SOURCE + "_two";
        try (PreparedNativeStore storage = PreparedNativeStore.create();
                ServerHandle server = Tiers.IN_PROCESS.launch(storage);
                var configuration = MongoConfigurationDomain.openExisting(new MongoConnectionSettings(
                        storage.configurationUri(), null, Duration.ofSeconds(5)))) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);
            var original = snapshotTwoSourceResources(sourceOne, sourceTwo, secondSource, target, true);
            control.apply(original);
            control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", sourceOne.toString()));
            control.discoverSchema(secondSource, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", sourceTwo.toString()));
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            awaitState(control, PipelineState.COMPLETED);
            awaitPriority(control, target, ORDERS, "1", "from-one");

            control.stop(PIPELINE, true);
            Await.until("clearing stop to settle as CLEARED", BOUND,
                    () -> "CLEARED".equals(control.pipelineStatus(PIPELINE).get("stopState")),
                    () -> control.pipelineStatus(PIPELINE).toString());
            assertThat(configuration.pipelineStates().read(PIPELINE).orElseThrow().stateGeneration()).isEqualTo(2);

            if (removeSecondSource) {
                control.apply(snapshotRenamedSingleSourceResources(sourceOne, target, ORDERS, "renamed_"));
            } else {
                // The originally reported edit changes only one target table name. Keep both source
                // bindings, selection, and read mode exactly as in the first successful run.
                String pipelineFile = PIPELINE + ".tap.yml";
                String edited = original.get(pipelineFile).replace(
                        "sync: [{source: %s}]".formatted(TARGET),
                        "sync: [{source: %s, rename: {map: {%s: renamed_%s}}}]".formatted(TARGET, ORDERS, ORDERS));
                assertThat(edited).isNotEqualTo(original.get(pipelineFile));
                var workspace = new LinkedHashMap<>(original);
                workspace.put(pipelineFile, edited);
                control.apply(workspace);
            }
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            awaitState(control, PipelineState.COMPLETED);
            awaitPriority(control, target, "renamed_" + ORDERS, "1", "from-one");
            if (!removeSecondSource) {
                awaitPriority(control, target, CUSTOMERS, "1", "from-two");
            }
            assertThat(control.failureCode(PIPELINE)).isEmpty();
            assertThat(configuration.pipelineStates().read(PIPELINE).orElseThrow().stateGeneration()).isEqualTo(3);
        }
    }

    @Test
    void retainedSnapshotOnlyStartRefusesRemovedTableBeforeStartingRuntimeOrder(@TempDir Path temporary) throws Exception {
        Path source = Files.createDirectory(temporary.resolve("source"));
        Path target = Files.createDirectory(temporary.resolve("target"));
        FileEndpoints.replaceTable(source.resolve(ORDERS + ".csv"), "id,priority\n1,initial\n");
        FileEndpoints.replaceTable(source.resolve(CUSTOMERS + ".csv"), "id,priority\n1,cust\n");
        byte[] connector = CdcRecoveryFixture.connectorJar(E2eConnectorJar.buildInto(
                Files.createDirectory(temporary.resolve("connectors"))));
        try (PreparedNativeStore storage = PreparedNativeStore.create();
                ServerHandle server = Tiers.IN_PROCESS.launch(storage)) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);
            control.apply(snapshotSingleSourceResources(source, target, ORDERS + ", " + CUSTOMERS));
            control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            awaitState(control, PipelineState.COMPLETED);

            control.stop(PIPELINE, false);
            awaitState(control, PipelineState.STOPPED);

            control.apply(snapshotSingleSourceResources(source, target, ORDERS));
            control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            PipelineIntentSnapshot retainedIntent = intent(storage);
            var response = postLifecycle(server, control, LifecycleVerb.START);
            assertThat(response.statusCode()).as("the retained selection refusal: %s", response.body()).isEqualTo(500);
            var refusal = (Map<?, ?>) JsonReader.parse(response.body());
            assertThat(refusal.get("code")).isEqualTo(IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN.code());
            assertThat(intent(storage)).isEqualTo(retainedIntent);
        }
    }

    @Test
    void retainedSharedSnapshotCannotCommitAChangeToCdcBeforeClearing(@TempDir Path temporary) throws Exception {
        Path source = Files.createDirectory(temporary.resolve("source"));
        Path target = Files.createDirectory(temporary.resolve("target"));
        FileEndpoints.replaceTable(source.resolve(ORDERS + ".csv"), "id,priority\n1,initial\n");
        byte[] connector = CdcRecoveryFixture.connectorJar(E2eConnectorJar.buildInto(
                Files.createDirectory(temporary.resolve("connectors"))));
        try (PreparedNativeStore storage = PreparedNativeStore.create();
                ServerHandle server = Tiers.IN_PROCESS.launch(storage)) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);
            var workspace = snapshotSingleSourceResources(source, target, ORDERS);
            control.apply(workspace);
            control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            awaitState(control, PipelineState.COMPLETED);
            awaitPriority(control, target, ORDERS, "1", "initial");
            control.stop(PIPELINE, false);
            awaitState(control, PipelineState.STOPPED);

            String file = PIPELINE + ".tap.yml";
            String snapshot = workspace.get(file);
            var retained = intent(storage);
            for (String nextMode : List.of("snapshot_and_cdc", "cdc_only")) {
                workspace.put(file, snapshot.replace("read_mode: snapshot_only", "read_mode: " + nextMode));
                control.apply(workspace);
                var response = postLifecycle(server, control, LifecycleVerb.START);
                assertThat(response.statusCode()).as("start with %s: %s", nextMode, response.body()).isEqualTo(500);
                var refusal = (Map<?, ?>) JsonReader.parse(response.body());
                assertThat(refusal.get("code")).isEqualTo(IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN.code());
                assertThat(intent(storage)).isEqualTo(retained);
                assertThat(control.state(PIPELINE)).contains(PipelineState.STOPPED);
            }
        }
    }

    @Test
    void editingSourceTablesWhileClearedWithoutChangingPipelineHashRebuildsCleanlyOnStart(@TempDir Path temporary)
            throws Exception {
        Path source = Files.createDirectory(temporary.resolve("source"));
        Path target = Files.createDirectory(temporary.resolve("target"));
        FileEndpoints.replaceTable(source.resolve(ORDERS + ".csv"), "id,priority\n1,v1\n");
        FileEndpoints.replaceTable(source.resolve(CUSTOMERS + ".csv"), "id,priority\n1,c1\n");
        byte[] connector = CdcRecoveryFixture.connectorJar(E2eConnectorJar.buildInto(
                Files.createDirectory(temporary.resolve("connectors"))));
        try (PreparedNativeStore storage = PreparedNativeStore.create();
                ServerHandle server = Tiers.IN_PROCESS.launch(storage);
                var configuration = MongoConfigurationDomain.openExisting(new MongoConnectionSettings(
                        storage.configurationUri(), null, Duration.ofSeconds(5)))) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);
            control.apply(snapshotSingleSourceResources(source, target, ORDERS + ", " + CUSTOMERS));
            control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            awaitState(control, PipelineState.COMPLETED);

            control.stop(PIPELINE, true);
            Await.until("clearing stop to settle as CLEARED", BOUND,
                    () -> "CLEARED".equals(control.pipelineStatus(PIPELINE).get("stopState")),
                    () -> control.pipelineStatus(PIPELINE).toString());
            assertThat(configuration.pipelineStates().read(PIPELINE).orElseThrow().stateGeneration()).isEqualTo(2);

            FileEndpoints.replaceTable(source.resolve(ORDERS + ".csv"), "id,priority\n1,v2\n");
            // Edit only SourceResource.tables (pipeline.tap.yml stays identical) while CLEARED.
            control.apply(snapshotSingleSourceResources(source, target, ORDERS));
            control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            awaitState(control, PipelineState.COMPLETED);
            awaitPriority(control, target, ORDERS, "1", "v2");
            assertThat(control.failureCode(PIPELINE)).isEmpty();
            assertThat(configuration.pipelineStates().read(PIPELINE).orElseThrow().stateGeneration()).isEqualTo(3);
        }
    }

    @Test
    void clearingARunningPipelineReservesTheRevisionBeforeValidation(@TempDir Path temporary) throws Exception {
        Path source = Files.createDirectory(temporary.resolve("source"));
        Path target = Files.createDirectory(temporary.resolve("target"));
        FileEndpoints.replaceTable(source.resolve(ORDERS + ".csv"), "id,priority\n1,initial\n");
        byte[] connector = CdcRecoveryFixture.connectorJar(E2eConnectorJar.buildInto(
                Files.createDirectory(temporary.resolve("connectors"))));
        try (var mongo = ClearStateCompletionInterleaving.startMongo();
                var storage = PreparedNativeStore.createOn(mongo);
                var server = Tiers.IN_PROCESS.launch(storage);
                var client = MongoClients.create(storage.configurationUri())) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);
            control.apply(resources(source, target, true, ORDERS));
            control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            awaitPriority(control, target, ORDERS, "1", "initial");

            var original = NativePipelineScopes.current(storage, PIPELINE);
            var db = client.getDatabase(storage.configurationDatabase());
            var reservation = new Document("command.findAndModify", "configuration_version")
                    .append("command.query._id", "configuration").append("command.startTransaction", true);
            db.runCommand(new Document("profile", 1).append("filter", reservation));
            try {
                control.stop(PIPELINE, true);
                NativePipelineScopes.awaitCleared(control, storage, original, BOUND);
                assertThat(db.getCollection("system.profile").countDocuments(reservation))
                        .as("a clearing stop must reserve the CONFIG revision before reading its snapshot").isPositive();
            } finally {
                db.runCommand(new Document("profile", 0).append("filter", "unset"));
            }
        }
    }

    @Configuration(proxyBeanMethods = false)
    public static class ResumeRequests {
        private record Request(MongoFindGate gate, CompletableFuture<Map<String, Object>> reading) {}
        private static final Map<Integer, Request> gates = new ConcurrentHashMap<>();

        @Bean FilterRegistrationBean<Filter> gateResume() {
            var registration = new FilterRegistrationBean<Filter>((request, response, chain) -> {
                var held = gates.get(request.getLocalPort());
                if (held == null) chain.doFilter(request, response);
                else try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                    held.gate().doFilter(request, response, chain);
                    held.reading().complete(diagnostics.snapshot());
                }
            });
            registration.addUrlPatterns("/api/pipelines/" + PIPELINE + ":resume");
            registration.setOrder(Integer.MIN_VALUE);
            return registration;
        }
    }

    @Test
    void retainedDirectFallbackSurvivesAnUnrelatedSourceDescriptionEdit() throws Exception {
        Path orders = Files.createDirectory(temporary.resolve("orders"));
        Path customers = Files.createDirectory(temporary.resolve("customers"));
        Path target = Files.createDirectory(temporary.resolve("target"));
        FileEndpoints.replaceTable(orders.resolve(ORDERS + ".csv"), "id,priority\n1,initial\n");
        FileEndpoints.replaceTable(customers.resolve(CUSTOMERS + ".csv"), "id,priority\n1,peer\n");
        byte[] connector = CdcRecoveryFixture.connectorJar(E2eConnectorJar.buildInto(
                Files.createDirectory(temporary.resolve("connectors"))));
        try (var storage = PreparedNativeStore.create();
                var documents = new NativeSrsDocuments(storage);
                ServerHandle server = Tiers.IN_PROCESS.launch(storage)) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);
            String peer = "customer_source";
            var files = snapshotTwoSourceResources(orders, customers, peer, target, true);
            files.compute(PIPELINE + ".tap.yml", (id, yaml) -> yaml.replace("snapshot_only", "snapshot_and_cdc"));
            control.apply(files);
            control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", orders.toString()));
            control.discoverSchema(peer, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", customers.toString()));
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            awaitState(control, PipelineState.RUNNING);
            awaitPriority(control, target, CUSTOMERS, "1", "peer");
            awaitPriority(control, target, ORDERS, "1", "initial");
            CdcRecoveryFixture.change(orders, 1, ORDERS, "1", "initial", "shared");
            awaitPriority(control, target, ORDERS, "1", "shared");
            Await.until("shared ACK", BOUND, () -> hasCdcAck(state(documents, true, 1)),
                    () -> String.valueOf(state(documents, true, 1)));
            control.lifecycle(PIPELINE, LifecycleVerb.PAUSE);
            awaitState(control, PipelineState.PAUSED);
            String file = SOURCE + ".tap.yml";
            control.apply(Map.of(file, files.get(file) + "srs: {enabled: false}\n"));
            CdcRecoveryFixture.change(orders, 2, ORDERS, "1", "shared", "direct");
            control.lifecycle(PIPELINE, LifecycleVerb.RESUME);
            awaitState(control, PipelineState.RUNNING);
            awaitPriority(control, target, ORDERS, "1", "direct");
            Await.until("direct ACK", BOUND, () -> hasCdcAck(state(documents, false, 1)),
                    () -> String.valueOf(state(documents, false, 1)));
            control.lifecycle(PIPELINE, LifecycleVerb.PAUSE);
            awaitState(control, PipelineState.PAUSED);
            var paused = state(documents, false, 1);
            var original = intent(storage);
            var previous = control.contentHash(peer);
            String peerFile = peer + ".tap.yml";
            control.apply(Map.of(peerFile, files.get(peerFile) + "metadata: {description: updated}\n"));
            assertThat(control.contentHash(peer)).isNotEqualTo(previous);
            assertThat(intent(storage)).isEqualTo(original);
            CdcRecoveryFixture.change(orders, 3, ORDERS, "1", "direct", "queued");
            var response = postLifecycle(server, control, LifecycleVerb.RESUME);
            assertThat(response.statusCode()).as("resume retained fallback: %s", response.body()).isEqualTo(200);
            awaitState(control, PipelineState.RUNNING);
            awaitPriority(control, target, ORDERS, "1", "queued");
            assertThat(intent(storage).scope()).isEqualTo(original.scope());
            assertThat(state(documents, false, 1).key()).isEqualTo(paused.key());
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"physical", "metadata", "unchanged"})
    void legacySharedResume(String edit) throws Exception {
        Path source = Files.createDirectory(temporary.resolve("source"));
        Path target = Files.createDirectory(temporary.resolve("target"));
        FileEndpoints.replaceTable(source.resolve(ORDERS + ".csv"), "id,priority\n1,initial\n");
        byte[] connector = CdcRecoveryFixture.connectorJar(E2eConnectorJar.buildInto(
                Files.createDirectory(temporary.resolve("connectors"))));
        try (var storage = PreparedNativeStore.create(); var documents = new NativeSrsDocuments(storage);
                var server = Tiers.IN_PROCESS.launch(storage); var mongo = MongoClients.create(storage.configurationUri())) {
            var control = startWithConfirmedChange(server, storage, documents, connector, source, target, true);
            control.lifecycle(PIPELINE, LifecycleVerb.PAUSE);
            awaitState(control, PipelineState.PAUSED);
            var paused = intent(storage);
            var saved = state(documents, true, 1);
            assertThat(hasCdcAck(saved)).isTrue();
            var mapping = SystemCollections.OPERATOR_GENERATIONS.on(mongo.getDatabase(storage.configurationDatabase()));
            assertThat(mapping.updateOne(new Document("_id", PIPELINE),
                    new Document("$unset", new Document("connectorBindings", ""))).getModifiedCount()).isEqualTo(1);
            String file = SOURCE + ".tap.yml";
            boolean physical = edit.equals("physical");
            if (physical) {
                Path other = Files.createDirectory(temporary.resolve("other"));
                FileEndpoints.replaceTable(other.resolve(ORDERS + ".csv"), "id,priority\n1,other\n");
                control.apply(Map.of(file, resources(other, target, true, ORDERS).get(file)));
                control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", other.toString()));
            } else if (edit.equals("metadata")) {
                control.apply(Map.of(file, resources(source, target, true, ORDERS).get(file)
                        + "metadata: {description: edit}\n"));
            }
            assertThat(intent(storage)).isEqualTo(paused);
            if (!physical) CdcRecoveryFixture.change(source, 2, ORDERS, "1", "confirmed", "queued");
            var response = postLifecycle(server, control, LifecycleVerb.RESUME);
            if (physical) {
                assertThat(response.statusCode()).isEqualTo(500);
                assertThat(((Map<?, ?>) JsonReader.parse(response.body())).get("code"))
                        .isEqualTo(IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN.code());
                assertThat(intent(storage)).isEqualTo(paused);
                assertThat(state(documents, true, 1).cursor()).isEqualTo(saved.cursor());
            } else {
                assertThat(response.statusCode()).isEqualTo(200);
                awaitState(control, PipelineState.RUNNING);
                awaitPriority(control, target, ORDERS, "1", "queued");
                assertThat(intent(storage).scope()).isEqualTo(paused.scope());
            }
        }
    }

    @Test
    void racingSourceEdit() throws Exception {
        for (boolean shared : List.of(true, false)) {
            Path scenario = Files.createDirectory(temporary.resolve(shared ? "shared" : "direct"));
            Path source = Files.createDirectory(scenario.resolve("source"));
            Path target = Files.createDirectory(scenario.resolve("target"));
            FileEndpoints.replaceTable(source.resolve(ORDERS + ".csv"), "id,priority\n1,initial\n");
            FileEndpoints.replaceTable(source.resolve(CUSTOMERS + ".csv"), "id,priority\n1,new-customer\n");
            byte[] connector = CdcRecoveryFixture.connectorJar(E2eConnectorJar.buildInto(
                    Files.createDirectory(scenario.resolve("connectors"))));
            try (var storage = PreparedNativeStore.create();
                    var documents = new NativeSrsDocuments(storage);
                    var server = InProcessServer.startPrepared(storage, List.of("--spring.main.sources=" + ResumeRequests.class.getName()))) {
                var control = startWithConfirmedChange(server, storage, documents, connector, source, target, shared);
                control.lifecycle(PIPELINE, LifecycleVerb.PAUSE);
                awaitState(control, PipelineState.PAUSED);
                var original = intent(storage);
                var response = resumeDuring(server, control, storage, original, () -> {
                    String before = control.contentHash(SOURCE);
                    String file = SOURCE + ".tap.yml";
                    control.apply(Map.of(file, resources(source, target, shared, ORDERS + ", " + CUSTOMERS).get(file)));
                    assertThat(control.contentHash(SOURCE)).isNotEqualTo(before);
                });
                assertThat(response.statusCode()).as("concurrent edit: %s", response.body()).isEqualTo(412);
                var conflict = ControlPlane.interpretRefusal(response.statusCode(), response.body(), "racing resume");
                assertThat(conflict.code()).isEqualTo(SourceError.VERSION_CONFLICT.code());
                assertThat(conflict.params()).containsEntry("id", SOURCE);
                var details = (Map<?, ?>) JsonReader.parse(response.body());
                assertThat(String.valueOf(details.get("message"))).contains(SOURCE, "changed");
                assertThat(String.valueOf(details.get("solution"))).contains("Read the current Source", "retry");
                assertThat(response.body()).doesNotContain(control.credential(), source.toString(), target.toString());
                assertThat(control.state(PIPELINE)).contains(PipelineState.PAUSED);
                assertThat(intent(storage)).isEqualTo(original);
                control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
                var retry = postLifecycle(server, control, LifecycleVerb.RESUME);
                assertThat(retry.statusCode()).as("retry: %s", retry.body()).isEqualTo(shared ? 409 : 500);
                assertThat(Document.parse(retry.body())).containsEntry("code",
                        shared ? IoError.PIPELINE_TABLE_SELECTION_REBUILD_REQUIRED.code()
                        : IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN.code());
                assertThat(intent(storage)).isEqualTo(original);
            }
        }
    }

    private static HttpResponse<String> resumeDuring(ServerHandle server, ControlPlane control,
            PreparedNativeStore storage, PipelineIntentSnapshot original, Runnable edit) throws Exception {
        // Freeze the request after the CACHE snapshot starts, before it reads its retained claim.
        var gate = new MongoFindGate(SystemCollections.CACHE_WORKLOAD_CLAIMS.collectionName(), BOUND);
        int port = server.baseUrl().getPort();
        var request = new ResumeRequests.Request(gate, new CompletableFuture<>());
        ResumeRequests.gates.put(port, request);
        var result = CompletableFuture.supplyAsync(() -> control.sourceResponse("POST",
                "/api/pipelines/" + PIPELINE + ":resume", null, null, BOUND.plusSeconds(10)));
        try {
            assertThat(gate.awaitEntry(BOUND)).isTrue();
            edit.run();
            assertThat(intent(storage)).isEqualTo(original);
        } finally {
            ResumeRequests.gates.remove(port, request);
            gate.release();
        }
        var response = result.get();
        assertThat(gate.timedOut()).isFalse();
        var reading = request.reading().get(BOUND.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
        assertThat(reading).containsEntry("complete", true).containsEntry("grouped_as_other", 0);
        var totals = (Map<?, ?>) reading.get("mongo");
        var groups = ((List<?>) reading.get("mongo_groups")).stream().map(row -> (Map<?, ?>) row)
                .map(row -> row.get("collection") + "/" + row.get("command") + "=" + row.get("started")).toList();
        System.out.println("Retained RESUME " + response.statusCode() + " " + totals + " " + groups);
        assertThat(((Number) totals.get("started")).longValue()).isBetween(1L, 256L);
        assertThat(((Number) totals.get("failures")).longValue()).isZero();
        return response;
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void retainedSharedResumeRechecksDiscoveryAndCapture(boolean discovery) throws Exception {
        Path source = Files.createDirectory(temporary.resolve("source"));
        Path target = Files.createDirectory(temporary.resolve("target"));
        FileEndpoints.replaceTable(source.resolve(ORDERS + ".csv"), "id,priority\n1,initial\n");
        byte[] connector = CdcRecoveryFixture.connectorJar(E2eConnectorJar.buildInto(
                Files.createDirectory(temporary.resolve("connectors"))));
        try (var storage = PreparedNativeStore.create();
                var documents = new NativeSrsDocuments(storage);
                var server = InProcessServer.startPrepared(storage, List.of("--spring.main.sources=" + ResumeRequests.class.getName()))) {
            String tables = "/^(orders|customers)$/";
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            startWithConfirmedChange(control, documents, connector, source, target, true, tables);
            control.lifecycle(PIPELINE, LifecycleVerb.PAUSE);
            awaitState(control, PipelineState.PAUSED);
            var original = intent(storage);
            var paused = state(documents, true, 1);
            String before = control.contentHash(SOURCE);
            HttpResponse<String> response;
            if (discovery) {
                FileEndpoints.replaceTable(source.resolve(CUSTOMERS + ".csv"), "id,priority\n1,additional\n");
                response = resumeDuring(server, control, storage, original, () ->
                        control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString())));
                assertThat(control.contentHash(SOURCE)).isEqualTo(before);
            } else {
                Path other = Files.createDirectory(temporary.resolve("other"));
                FileEndpoints.replaceTable(other.resolve(ORDERS + ".csv"), "id,priority\n1,other\n");
                String file = SOURCE + ".tap.yml";
                control.apply(Map.of(file, resources(other, target, true, tables).get(file)));
                control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", other.toString()));
                assertThat(control.contentHash(SOURCE)).isNotEqualTo(before);
                response = resumeDuring(server, control, storage, original, () -> {});
            }
            assertThat(response.statusCode()).as("retained response: %s", response.body()).isEqualTo(discovery ? 409 : 500);
            assertThat(Document.parse(response.body())).containsEntry("code", discovery
                    ? IoError.PIPELINE_TABLE_SELECTION_REBUILD_REQUIRED.code() : IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN.code());
            assertThat(response.body()).contains("Clear all state", "full load").doesNotContain(temporary.toString());
            assertThat(intent(storage)).isEqualTo(original);
            assertThat(control.state(PIPELINE)).contains(PipelineState.PAUSED);
            assertThat(state(documents, true, 1).cursor()).isEqualTo(paused.cursor());
            awaitPriority(control, target, ORDERS, "1", "confirmed");
        }
    }

    @Test
    void unchangedSelectionResumesFromThePausedPosition() throws Exception {
        for (boolean shared : List.of(true, false)) {
            Path scenario = Files.createDirectory(temporary.resolve(shared ? "shared" : "direct"));
            Path source = Files.createDirectory(scenario.resolve("source"));
            Path target = Files.createDirectory(scenario.resolve("target"));
            FileEndpoints.replaceTable(source.resolve(ORDERS + ".csv"), "id,priority\n1,initial\n");
            byte[] connector = CdcRecoveryFixture.connectorJar(E2eConnectorJar.buildInto(
                    Files.createDirectory(scenario.resolve("connectors"))));
            try (var storage = PreparedNativeStore.create();
                    var documents = new NativeSrsDocuments(storage);
                    ServerHandle server = Tiers.IN_PROCESS.launch(storage)) {
                var control = startWithConfirmedChange(server, storage, documents, connector, source, target, shared);
                control.lifecycle(PIPELINE, LifecycleVerb.PAUSE);
                awaitState(control, PipelineState.PAUSED);
                var paused = state(documents, shared, 1);
                var scope = intent(storage).scope();

                // This change exists only in the journal. A new snapshot cannot deliver it.
                CdcRecoveryFixture.change(source, 2, ORDERS, "1", "confirmed", "queued");
                assertThat(priority(target, ORDERS, "1")).isEqualTo("confirmed");
                control.lifecycle(PIPELINE, LifecycleVerb.RESUME);
                awaitState(control, PipelineState.RUNNING);
                awaitPriority(control, target, ORDERS, "1", "queued");
                Await.until("the resumed consumer to acknowledge the queued change", BOUND, () -> {
                    var current = state(documents, shared, 1);
                    return hasCdcAck(current) && !current.cursor().get("sinkAcked").equals(paused.cursor().get("sinkAcked"));
                }, () -> String.valueOf(state(documents, shared, 1)));
                assertThat(intent(storage).scope()).isEqualTo(scope);
                var resumed = state(documents, shared, 1);
                assertThat(resumed.key()).isEqualTo(paused.key());
                for (String field : List.of("snapshotEpoch", "cdcStartPosition", "snapshotCompletedTables"))
                    assertThat(resumed.cursor()).as(field).containsEntry(field, paused.cursor().get(field));
            }
        }
    }

    private static ControlPlane startWithConfirmedChange(ServerHandle server, PreparedNativeStore storage,
            NativeSrsDocuments documents, byte[] connector, Path source, Path target, boolean shared) throws Exception {
        ControlPlane control = new ControlPlane(server.baseUrl());
        storage.loginAndAwaitBusiness(control);
        startWithConfirmedChange(control, documents, connector, source, target, shared, ORDERS);
        return control;
    }

    private static void startWithConfirmedChange(ControlPlane control, NativeSrsDocuments documents,
            byte[] connector, Path source, Path target, boolean shared, String tables) throws Exception {
        control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);
        control.apply(resources(source, target, shared, tables));
        control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
        control.lifecycle(PIPELINE, LifecycleVerb.START);
        awaitState(control, PipelineState.RUNNING);
        awaitPriority(control, target, ORDERS, "1", "initial");
        FileEndpoints.replaceTable(source.resolve(ORDERS + ".csv"), "id,priority\n1,confirmed\n");
        CdcRecoveryFixture.change(source, 1, ORDERS, "1", "initial", "confirmed");
        awaitPriority(control, target, ORDERS, "1", "confirmed");
        Await.until("the original change to have an actual source-token acknowledgement", BOUND,
                () -> hasCdcAck(state(documents, shared, 1)), () -> String.valueOf(state(documents, shared, 1)));
    }

    private void retainedStartsRejectAddedTablesAndOnlyAnExplicitFullLoadAppliesThem(
            boolean shared, LifecycleVerb verb, Path temporary, boolean controlledClear) throws Exception {
        Path source = Files.createDirectory(temporary.resolve("source"));
        Path target = Files.createDirectory(temporary.resolve("target"));
        FileEndpoints.replaceTable(source.resolve(ORDERS + ".csv"), "id,priority\n1,initial\n");
        FileEndpoints.replaceTable(source.resolve(CUSTOMERS + ".csv"), "id,priority\n1,new-customer\n");
        byte[] connector = CdcRecoveryFixture.connectorJar(E2eConnectorJar.buildInto(
                Files.createDirectory(temporary.resolve("connectors"))));
        try (var mongo = controlledClear ? ClearStateCompletionInterleaving.startMongo() : null;
                PreparedNativeStore storage = mongo == null ? PreparedNativeStore.create() : PreparedNativeStore.createOn(mongo);
                NativeSrsDocuments documents = new NativeSrsDocuments(storage);
                ServerHandle server = Tiers.IN_PROCESS.launch(storage)) {
            var control = startWithConfirmedChange(server, storage, documents, connector, source, target, shared);
            PipelineState retained = verb == LifecycleVerb.RESUME ? PipelineState.PAUSED : PipelineState.STOPPED;
            if (verb == LifecycleVerb.RESUME) control.lifecycle(PIPELINE, LifecycleVerb.PAUSE);
            else control.stop(PIPELINE, false);
            awaitState(control, retained);
            Saved before = state(documents, shared, 1);
            assertThat(before).isNotNull();
            var batches = shared ? List.<Document>of() : documents.directBatches(before.key());

            FileEndpoints.replaceTable(source.resolve(ORDERS + ".csv"), "id,priority\n1,while-stopped\n");
            CdcRecoveryFixture.change(source, 2, ORDERS, "1", "confirmed", "while-stopped");
            control.apply(resources(source, target, shared, ORDERS + ", " + CUSTOMERS));
            control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            PipelineIntentSnapshot originalIntent = intent(storage);
            var response = postLifecycle(server, control, verb);
            assertThat(response.statusCode()).as("the retained selection refusal: %s", response.body()).isEqualTo(shared ? 409 : 500);
            var refusal = (Map<?, ?>) JsonReader.parse(response.body());
            assertThat(refusal.get("code")).isEqualTo(shared ? IoError.PIPELINE_TABLE_SELECTION_REBUILD_REQUIRED.code()
                    : IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN.code());
            assertThat(String.valueOf(refusal.get("message"))).contains("Clear all state", "full load");
            assertThat(intent(storage)).as("a refused start or resume never commits a new desired intent or revision")
                    .isEqualTo(originalIntent);
            Await.until("the retained state after a refused start or resume", Duration.ofSeconds(10),
                    () -> control.state(PIPELINE).filter(retained::equals).isPresent(),
                    () -> "state=" + control.state(PIPELINE));
            Saved refused = state(documents, shared, 1);
            assertThat(refused.key()).isEqualTo(before.key());
            assertThat(refused.tables()).containsExactly(ORDERS);
            for (String field : List.of("snapshotEpoch", "cdcStartPosition", "snapshotCompletedTables", "sinkAcked"))
                assertThat(refused.cursor().get(field)).as("retained %s", field).isEqualTo(before.cursor().get(field));
            if (verb == LifecycleVerb.START) {
                assertThat(refused.raw()).isEqualTo(before.raw());
                if (!shared) assertThat(documents.directBatches(before.key())).isEqualTo(batches);
            }
            assertThat(priority(target, ORDERS, "1")).isEqualTo("confirmed");
            assertThat(priority(target, CUSTOMERS, "1")).isNull();

            try (var interleaving = controlledClear
                    ? new ClearStateCompletionInterleaving((InProcessServer) server, storage, PIPELINE) : null) {
                PipelineIntentScope originalScope = intent(storage).scope();
                control.stop(PIPELINE, true);
                if (interleaving != null) interleaving.holdBeforeReplacement();
                awaitClearCompletion(control, storage, originalScope, interleaving);
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                awaitState(control, PipelineState.RUNNING);
                awaitPriority(control, target, ORDERS, "1", "while-stopped");
                awaitPriority(control, target, CUSTOMERS, "1", "new-customer");
                Await.until("the full load to confirm both selected tables in exactly one successor generation", BOUND,
                        () -> {
                            Saved current = state(documents, shared, 2);
                            return current != null && current.cursor().getList("snapshotCompletedTables", String.class, List.of())
                                    .containsAll(List.of(ORDERS, CUSTOMERS));
                        }, () -> String.valueOf(state(documents, shared, 2)));
                Saved rebuilt = state(documents, shared, 2);
                assertThat(rebuilt.tables()).containsExactlyInAnyOrder(ORDERS, CUSTOMERS);
                if (shared) assertThat(rebuilt.key()).isEqualTo(before.key());
                else {
                    assertThat(rebuilt.key().getString("channelId")).isEqualTo(before.key().getString("channelId"));
                    assertThat(rebuilt.key().getString("captureId")).isNotEqualTo(before.key().getString("captureId"));
                }
                try (var configuration = MongoConfigurationDomain.openExisting(new MongoConnectionSettings(
                        storage.configurationUri(), null, Duration.ofSeconds(5)))) {
                    assertThat(configuration.pipelineStates().read(PIPELINE).orElseThrow().stateGeneration()).isEqualTo(2);
                }
                Await.until("the new run to publish the two full table reads", BOUND,
                        () -> Long.valueOf(1).equals(control.snapshotRowsRead(PIPELINE).get(CUSTOMERS)),
                        () -> String.valueOf(control.snapshotRowsRead(PIPELINE)));
                assertThat(control.snapshotRowsRead(PIPELINE)).containsEntry(ORDERS, 1L).containsEntry(CUSTOMERS, 1L);
                CdcRecoveryFixture.change(source, 3, ORDERS, "2", "", "after-full");
                awaitPriority(control, target, ORDERS, "2", "after-full");
                assertThat(control.state(PIPELINE)).contains(PipelineState.RUNNING);
            }
        }
    }

    private record Saved(Document key, List<String> tables, Document cursor, Document raw) {}

    private record ClearConfiguration(long revision, CacheBusinessScope business, PipelineStateMapping mapping,
            PipelinePreparation preparation, PipelineIntentSnapshot intent) {
        static ClearConfiguration read(MongoConfigurationDomain configuration) {
            return new ClearConfiguration(configuration.configurationRevision(),
                    configuration.bindings().cachePreparation().map(value -> value.businessScope()).orElse(null),
                    configuration.pipelineStates().read(PIPELINE).orElse(null),
                    configuration.preparations().read(PIPELINE).orElse(null),
                    configuration.intents().load(PIPELINE).orElse(null));
        }

        void requireOriginalBusinessAndSingleSuccessor(PipelineIntentScope original) {
            if (business != null) assertThat(business).isEqualTo(new CacheBusinessScope(original.clusterId(), original.bindingVersion(),
                    original.cacheIncarnation()));
            if (mapping == null) return;
            assertThat(mapping.stateGeneration()).as("clear creates exactly one successor")
                    .isBetween(original.stateGeneration(), original.stateGeneration() + 1);
            assertThat(mapping.phase()).isIn(PipelineStateMapping.Phase.ACTIVE, PipelineStateMapping.Phase.REBUILDING);
        }

        boolean completed(PipelineIntentScope successor) {
            return business != null && mapping != null && preparation != null && intent != null
                    && mapping.stateGeneration() == successor.stateGeneration()
                    && mapping.phase() == PipelineStateMapping.Phase.ACTIVE && mapping.operationId() != null
                    && preparation.phase() == PipelinePreparation.Phase.COMPLETE
                    && successor.equals(preparation.scope()) && !intent.deleted() && successor.equals(intent.scope())
                    && intent.desired().targetState() == PipelineState.STOPPED
                    && !intent.desired().purgeState() && !intent.desired().reassemble();
        }
    }

    private static void awaitClearCompletion(ControlPlane control, PreparedNativeStore storage,
            PipelineIntentScope original, ClearStateCompletionInterleaving interleaving) {
        var successor = new PipelineIntentScope(original.clusterId(), original.bindingVersion(), original.cacheIncarnation(),
                original.pipelineId(), Math.addExact(original.stateGeneration(), 1));
        var successorScope = new Document("clusterId", successor.clusterId()).append("bindingVersion", successor.bindingVersion())
                .append("cacheIncarnation", successor.cacheIncarnation()).append("pipelineId", successor.pipelineId())
                .append("stateGeneration", successor.stateGeneration());
        var last = new AtomicReference<String>("no clear completion facts read");
        try (var configuration = MongoConfigurationDomain.openExisting(new MongoConnectionSettings(
                    storage.configurationUri(), null, Duration.ofSeconds(5)));
                var cache = MongoClients.create(storage.cacheUri())) {
            var checkpoints = SystemCollections.CACHE_PIPELINE_STATE.on(cache.getDatabase(storage.cacheDatabase()));
            Await.until(PIPELINE + " clear to complete in successor generation " + successor.stateGeneration(), BOUND, () -> {
                // Release storage after witnessing the retained observation and pending clear.
                if (interleaving != null) {
                    interleaving.observed(control, status -> assertThat(status)
                            .containsEntry("displayState", "STOPPING").doesNotContainKey("observedState")
                            .containsEntry("stopState", "CLEARING"));
                }
                var before = ClearConfiguration.read(configuration);
                before.requireOriginalBusinessAndSingleSuccessor(original);
                last.set("configuration=" + before);
                if (!before.completed(successor)) return false;
                var checkpoint = checkpoints.find(new Document("_id", PIPELINE)).first();
                var after = ClearConfiguration.read(configuration);
                after.requireOriginalBusinessAndSingleSuccessor(original);
                last.set("before=" + before + ", checkpoint=" + checkpoint + ", after=" + after);
                // CONFIG must still describe the same completion after reading its CACHE checkpoint.
                if (!before.equals(after)) return false;
                if (checkpoint == null) return false;
                assertThat(checkpoint.get("scope")).as("the completed successor's checkpoint scope").isEqualTo(successorScope);
                if (StateJson.parse(checkpoint.getString("stateJson")) != PipelineState.STOPPED) return false;
                System.out.println("clear completion proven before START: " + last.get());
                return true;
            }, last::get);
        }
    }

    private static PipelineIntentSnapshot intent(PreparedNativeStore storage) {
        try (var configuration = MongoConfigurationDomain.openExisting(new MongoConnectionSettings(
                storage.configurationUri(), null, Duration.ofSeconds(5)))) {
            return configuration.intents().load(PIPELINE).orElseThrow();
        }
    }

    private static Saved state(NativeSrsDocuments documents, boolean shared, long generation) {
        if (!shared) {
            Document channel = documents.directChannel(PIPELINE, SOURCE, generation);
            return channel == null ? null : new Saved(channel.get("_id", Document.class),
                    channel.getList("tables", String.class), channel.get("cursor", Document.class), channel);
        }
        Document member = documents.pipelineMembership(PIPELINE, SOURCE);
        if (member == null || member.getLong("stateGeneration") != generation) return null;
        Document key = member.get("_id", Document.class);
        Document cursor = documents.consumerOffset(key.getString("chain"), SrsConsumerId.of(PIPELINE, SOURCE).value());
        if (cursor == null || !member.get("stateGeneration").equals(cursor.get("stateGeneration"))
                || !member.get("revision").equals(cursor.get("membershipRevision"))) return null;
        return new Saved(key, member.getList("tables", String.class), cursor.get("progress", Document.class),
                new Document("member", member).append("cursor", cursor));
    }

    private static boolean hasCdcAck(Saved state) {
        if (state == null) return false;
        Document ack = state.cursor().get("sinkAcked", Document.class);
        return ack != null && ack.getString("token") != null
                && !ack.getString("token").equals(state.cursor().getString("cdcStartPosition"));
    }

    private static Map<String, String> resources(Path source, Path target, boolean shared, String tables) {
        var resources = new LinkedHashMap<String, String>();
        resources.put(SOURCE + ".tap.yml", """
                version: tapstate/v1
                kind: source
                id: %s
                connector: e2e_file
                config: {uri: "%s"}
                mode: cdc
                tables: [%s]
                """.formatted(SOURCE, source, tables));
        resources.put(TARGET + ".tap.yml", Workspaces.targetYaml(TARGET, target));
        resources.put(PIPELINE + ".tap.yml", """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: [{id: %s, srs: %s}]
                settings: {read_mode: snapshot_and_cdc}
                transforms:
                  - {id: all_rows, from: [/^(orders|customers)$/], type: filter, expr: "true"}
                serve:
                  from: all_rows
                  sync: [{source: %s}]
                """.formatted(PIPELINE, SOURCE, shared, TARGET));
        return resources;
    }

    private static HttpResponse<String> postLifecycle(ServerHandle server, ControlPlane control, LifecycleVerb verb)
            throws Exception {
        return HttpClient.newHttpClient().send(HttpRequest.newBuilder(server.baseUrl().resolve(
                        "/api/pipelines/" + PIPELINE + ":" + verb.id()))
                .timeout(Duration.ofSeconds(10)).header("Authorization", "Bearer " + control.credential())
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String cdcSourceYaml(String id, Path source, String tables) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: e2e_file
                config: {uri: "%s"}
                mode: cdc
                tables: [%s]
                """.formatted(id, source, tables);
    }

    private static Map<String, String> snapshotTwoSourceResources(Path sourceOne, Path sourceTwo, String secondSource,
            Path target, boolean shared) {
        var resources = new LinkedHashMap<String, String>();
        resources.put(SOURCE + ".tap.yml", cdcSourceYaml(SOURCE, sourceOne, ORDERS));
        resources.put(secondSource + ".tap.yml", cdcSourceYaml(secondSource, sourceTwo, CUSTOMERS));
        resources.put(TARGET + ".tap.yml", Workspaces.targetYaml(TARGET, target));
        resources.put(PIPELINE + ".tap.yml", snapshotPipelineYaml(
                "[{id: %s, srs: %s}, {id: %s, srs: %s}]".formatted(SOURCE, shared, secondSource, shared),
                "[{source: %s}]".formatted(TARGET)));
        return resources;
    }

    private static Map<String, String> snapshotRenamedSingleSourceResources(Path source, Path target, String tables,
            String prefix) {
        return snapshotSingleSourceResources(source, target, tables,
                "[{source: %s, rename: {prefix: \"%s\"}}]".formatted(TARGET, prefix));
    }

    private static Map<String, String> snapshotSingleSourceResources(Path source, Path target, String tables) {
        return snapshotSingleSourceResources(source, target, tables, "[{source: %s}]".formatted(TARGET));
    }

    private static Map<String, String> snapshotSingleSourceResources(Path source, Path target, String tables,
            String syncBlock) {
        var resources = new LinkedHashMap<String, String>();
        resources.put(SOURCE + ".tap.yml", cdcSourceYaml(SOURCE, source, tables));
        resources.put(TARGET + ".tap.yml", Workspaces.targetYaml(TARGET, target));
        resources.put(PIPELINE + ".tap.yml", snapshotPipelineYaml("[{id: %s, srs: true}]".formatted(SOURCE), syncBlock));
        return resources;
    }

    private static String snapshotPipelineYaml(String sourceList, String syncBlock) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: %s
                settings: {read_mode: snapshot_only}
                transforms:
                  - {id: all_rows, from: [/^(orders|customers)$/], type: filter, expr: "true"}
                serve:
                  from: all_rows
                  sync: %s
                """.formatted(PIPELINE, sourceList, syncBlock);
    }

    private static String priority(Path target, String table, String id) {
        List<String> lines = CdcRecoveryFixture.lines(target.resolve(table + ".csv"));
        if (lines.isEmpty()) return null;
        List<String> columns = List.of(lines.getFirst().split(",", -1));
        int idColumn = columns.indexOf("id"), priorityColumn = columns.indexOf("priority");
        for (String line : lines.subList(1, lines.size())) {
            String[] row = line.split(",", -1);
            if (idColumn >= 0 && priorityColumn >= 0 && row.length > Math.max(idColumn, priorityColumn)
                    && id.equals(row[idColumn])) return row[priorityColumn];
        }
        return null;
    }

    private static void awaitPriority(ControlPlane control, Path target, String table, String id, String value) {
        Await.until(table + " row " + id + " to hold " + value, BOUND,
                () -> value.equals(priority(target, table, id)),
                () -> "rows=" + CdcRecoveryFixture.lines(target.resolve(table + ".csv"))
                        + ", state=" + control.state(PIPELINE) + ", failure=" + control.failureCode(PIPELINE));
    }

    private static void awaitState(ControlPlane control, PipelineState expected) {
        Await.until(PIPELINE + " to reach " + expected, BOUND,
                () -> control.state(PIPELINE).filter(expected::equals).isPresent(),
                () -> "state=" + control.state(PIPELINE) + ", failure=" + control.failureCode(PIPELINE));
    }
}
