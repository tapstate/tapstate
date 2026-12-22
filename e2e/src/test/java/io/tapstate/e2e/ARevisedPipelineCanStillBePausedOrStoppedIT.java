package io.tapstate.e2e;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.core.lifecycle.LifecycleError;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.IoError;
import io.tapstate.testsupport.RequiresDocker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.testcontainers.containers.MongoDBContainer;

import static org.assertj.core.api.Assertions.assertThat;

@RequiresDocker
class ARevisedPipelineCanStillBePausedOrStoppedIT {
    private static final String PIPELINE = "edited_pipeline";
    private static final String PIPELINE_FILE = PIPELINE + ".tap.yml";
    private static final String SOURCE = "orders_source";
    private static final String TARGET = "orders_target";
    private static final Duration BOUND = Duration.ofSeconds(30);
    private static MongoDBContainer mongo;

    @BeforeAll
    static void startMongo() {
        mongo = ClearStateCompletionInterleaving.startMongo();
    }

    @AfterAll
    static void closeMongo() {
        if (mongo != null) mongo.close();
    }

    @ParameterizedTest(name = "{0}, {1}, purgeState={2}")
    @CsvSource({"RUNNING, PAUSE, false", "RUNNING, STOP, false", "RUNNING, STOP, true",
            "FAILED, PAUSE, false", "FAILED, STOP, false", "FAILED, STOP, true"})
    void theExistingRunCanBeControlledAfterItsDefinitionChanges(
            PipelineState initialState, LifecycleVerb verb, boolean purgeState, @TempDir Path directory) throws Exception {
        Path source = Files.createDirectory(directory.resolve("source"));
        Path target = Files.createDirectory(directory.resolve("target"));
        new FileEndpoints().seed(EndpointAddress.uri(source.toString()), "orders", SeedRows.generated(1));
        byte[] connector = Files.readAllBytes(E2eConnectorJar.buildInto(directory));
        String original = pipeline(initialState == PipelineState.FAILED
                ? "10 / (int(after.seq) - 1) > 0" : "int(after.seq) >= 17");
        String edited = pipeline("int(after.seq) >= 15");
        Map<String, String> workspace = new LinkedHashMap<>();
        workspace.put(SOURCE + ".tap.yml", Workspaces.cdcSourceYaml(SOURCE, source));
        workspace.put(TARGET + ".tap.yml", Workspaces.targetYaml(TARGET, target));
        workspace.put(PIPELINE_FILE, original);

        try (var storage = PreparedNativeStore.createOn(mongo);
                var server = InProcessServer.startPrepared(storage);
                var configuration = MongoConfigurationDomain.openExisting(
                        new MongoConnectionSettings(storage.configurationUri(), null, BOUND))) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);
            control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            control.apply(workspace);
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            Await.until("the pipeline to reach " + initialState, BOUND,
                    () -> control.state(PIPELINE).filter(initialState::equals).isPresent(),
                    () -> control.state(PIPELINE) + ", failure=" + control.failureCode(PIPELINE));
            if (initialState == PipelineState.FAILED) {
                assertThat(control.failureCode(PIPELINE)).contains("TS0450001");
            }
            var started = configuration.intents().load(PIPELINE).orElseThrow();
            String originalHash = control.contentHash(PIPELINE);
            assertThat(started.desired().targetState()).isEqualTo(PipelineState.RUNNING);
            assertThat(started.desired().revision()).isEqualTo(originalHash);

            workspace.put(PIPELINE_FILE, edited);
            control.apply(workspace);
            String editedHash = control.contentHash(PIPELINE);
            assertThat(editedHash).isNotEqualTo(originalHash);
            assertThat(configuration.intents().load(PIPELINE)).contains(started);

            if (initialState == PipelineState.FAILED && verb == LifecycleVerb.PAUSE) {
                var response = control.sourceRequest("POST", "/api/pipelines/" + PIPELINE + ":" + verb.id(),
                        null, null, 409);
                var refusal = ControlPlane.interpretRefusal(response.statusCode(), response.body(), "pausing " + PIPELINE);
                assertThat(refusal.code()).isEqualTo(LifecycleError.ILLEGAL_TRANSITION.code());
                assertThat(refusal.params()).containsEntry("from", initialState.name()).containsEntry("verb", verb.id());
                assertThat(configuration.intents().load(PIPELINE)).contains(started);
                assertThat(control.contentHash(PIPELINE)).isEqualTo(editedHash);
                assertThat(control.state(PIPELINE)).contains(PipelineState.FAILED);
                assertThat(control.failureCode(PIPELINE)).contains("TS0450001");
                return;
            }

            try {
                request(control, verb, purgeState);
            } catch (AssertionError refusal) {
                assertThat(refusal.getMessage()).contains(IoError.WORKLOAD_CLAIM_FENCED.code());
                assertThat(configuration.intents().load(PIPELINE)).contains(started);
                String statusAfterEdit = control.state(PIPELINE) + ", failure=" + control.failureCode(PIPELINE);
                workspace.put(PIPELINE_FILE, original);
                control.apply(workspace);
                assertThat(control.contentHash(PIPELINE)).isEqualTo(originalHash);
                assertThat(configuration.intents().load(PIPELINE)).contains(started);
                request(control, verb, purgeState);
                throw new AssertionError("%s with purgeState=%s was refused from %s after artifact %s replaced run revision %s. "
                        .formatted(verb, purgeState, initialState, editedHash, originalHash)
                        + "Status after the edit: " + statusAfterEdit + ". The same request succeeded after restoring the original hash.",
                        refusal);
            }
            var accepted = configuration.intents().load(PIPELINE).orElseThrow().desired();
            assertThat(accepted.targetState())
                    .isEqualTo(verb == LifecycleVerb.PAUSE ? PipelineState.PAUSED : PipelineState.STOPPED);
            if (!purgeState) {
                assertThat(accepted.revision()).isEqualTo(started.desired().revision());
                assertThat(accepted.assemblyRevision()).isEqualTo(started.desired().assemblyRevision());
            }
        }
    }

    private static void request(ControlPlane control, LifecycleVerb verb, boolean purgeState) {
        if (verb == LifecycleVerb.STOP) control.stop(PIPELINE, purgeState);
        else control.lifecycle(PIPELINE, verb);
    }

    private static String pipeline(String expression) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: %s
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - { id: classify, from: [orders], type: map, fields: { eligible: "=%s" } }
                serve:
                  from: classify
                  sync:
                    - source: %s
                """.formatted(PIPELINE, SOURCE, expression, TARGET);
    }
}
