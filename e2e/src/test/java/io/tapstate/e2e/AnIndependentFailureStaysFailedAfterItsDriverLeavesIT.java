package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.DockerGate;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

/** A connector failure remains an operator's FAILED run when its actuation claim changes hands. */
class AnIndependentFailureStaysFailedAfterItsDriverLeavesIT {

    private static final String PIPELINE = "failed_before_handover";
    private static final String SOURCE = "failed_before_handover_src";
    private static final String TARGET = "failed_before_handover_tgt";
    private static final String TABLE = "orders";
    private static final Duration TAKEOVER = Duration.ofMinutes(3);

    @BeforeAll
    static void requireDocker() {
        DockerGate.require();
    }

    @Test
    void aFailedCheckpointRetainsItsCauseAfterTheObservationIsLostAndTheProcessRestarts(@TempDir Path directory)
            throws IOException {
        byte[] connector = Files.readAllBytes(E2eConnectorJar.buildInto(directory));
        Path source = Files.createDirectories(directory.resolve("src"));
        Path target = Files.createDirectories(directory.resolve("tgt"));
        try (FileEndpoints files = new FileEndpoints();
                PreparedNativeStore storage = PreparedNativeStore.create().retainingConnectorDirectory();
                var mongo = MongoClients.create(storage.cacheUri())) {
            files.seed(EndpointAddress.uri(source.toString()), TABLE, SeedRows.generated(3));
            ControlPlane.Failure original;
            try (InProcessServer server = InProcessServer.startPrepared(storage)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);
                control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
                control.apply(resources(source, target));
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                original = Await.answered("the original coded sink failure", () -> control.failure(PIPELINE));
                assertThat(original.code()).isEqualTo("TS0060027");
                assertThat(original.params()).containsEntry("connector", E2eConnectorJar.CONNECTOR_ID);
                assertThat(server.stopPublishingObservations()).isEqualTo(1);
                server.awaitObservationWorkersIdle();
            }
            var observations = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(mongo.getDatabase(storage.cacheDatabase()));
            assertThat(observations.deleteMany(new Document("pipelineId", PIPELINE)).getDeletedCount()).isPositive();

            try (InProcessServer server = InProcessServer.startPrepared(storage)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                assertThat(control.state(PIPELINE)).contains(PipelineState.FAILED);
                assertThat(control.failure(PIPELINE)).contains(original);
            }
        }
    }

    @Test
    void aSinkThatFailsDuringTheJobPresenceCheckKeepsTheSameExecution(@TempDir Path directory) throws Exception {
        byte[] connector = Files.readAllBytes(E2eConnectorJar.buildInto(directory));
        Path source = Files.createDirectories(directory.resolve("src"));
        Path target = Files.createDirectories(directory.resolve("tgt"));
        Path signals = Files.createDirectories(directory.resolve("signals"));
        Path release = signals.resolve("release");
        try (FileEndpoints files = new FileEndpoints(); PreparedNativeStore storage = PreparedNativeStore.create();
                InProcessServer server = InProcessServer.startPrepared(storage)) {
            try {
                files.seed(EndpointAddress.uri(source.toString()), TABLE, SeedRows.generated(3));
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);
                control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
                control.apply(resources(source, target, ", hold_writes: \"" + signals + "\""));
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                Await.until("the original running job to reach the sink gate",
                        () -> Files.exists(signals.resolve("waiting")) && control.state(PIPELINE).filter(PipelineState.RUNNING::equals).isPresent(),
                        () -> String.valueOf(control.pipelineStatus(PIPELINE)));
                long generation = control.executionGenerationOf(PIPELINE).orElseThrow();
                assertThat(server.stopPublishingObservations()).isEqualTo(1);

                var released = new AtomicBoolean();
                try (var gate = server.beforeCheckingJobPresence(PIPELINE, actuator -> {
                    if (!released.compareAndSet(false, true)) return;
                    assertThat(actuator.failureFact(PIPELINE)).isEmpty();
                    try {
                        Files.writeString(release, "");
                    } catch (IOException failure) {
                        throw new UncheckedIOException(failure);
                    }
                    Await.answered("the original Jet job's sink failure", () -> actuator.failureFact(PIPELINE));
                })) {
                    assertThat(server.publishObservationsOnce()).isEqualTo(1);
                }

                assertThat(released).isTrue();
                assertThat(control.executionGenerationOf(PIPELINE)).contains(generation);
                assertThat(control.state(PIPELINE)).contains(PipelineState.FAILED);
                assertThat(control.failureCode(PIPELINE)).contains("TS0060027");
            } finally {
                Files.writeString(release, "");
            }
        }
    }

    @Test
    void aFailedSinkIsNotRetriedWhenItsDriverLeavesLater(@TempDir Path directory) throws IOException {
        byte[] connector = Files.readAllBytes(E2eConnectorJar.buildInto(directory));
        Path source = Files.createDirectories(directory.resolve("src"));
        Path target = Files.createDirectories(directory.resolve("tgt"));

        try (FileEndpoints files = new FileEndpoints()) {
            files.seed(EndpointAddress.uri(source.toString()), TABLE, SeedRows.generated(3));
            try (PreparedNativeStore storage = PreparedNativeStore.create();
                    TwoMemberCluster cluster = TwoMemberCluster.startPrepared(storage)) {
                cluster.awaitBothMembers();
                ControlPlane control = cluster.first();
                control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);
                control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID,
                        Map.of("uri", source.toString()));
                control.apply(resources(source, target));
                control.lifecycle(PIPELINE, LifecycleVerb.START);

                Await.until("the sink's own failure to be recorded", Duration.ofMinutes(1),
                        () -> control.state(PIPELINE).filter(PipelineState.FAILED::equals).isPresent()
                                && control.failureCode(PIPELINE).isPresent(),
                        () -> "state = " + control.state(PIPELINE) + ", failure = " + control.failureCode(PIPELINE));
                // Status can report the coded sink failure or its Jet wrapper. The member log
                // identifies the sink failure; the handover assertions below guard the behavior.
                assertThat(control.failureCode(PIPELINE)).isPresent();
                String driver = control.pipelineControllerOf(PIPELINE).orElseThrow();
                assertThat(Files.readString(cluster.processCarrying(driver).output()))
                        .contains("TS0060027");
                long failedExecution = control.executionGenerationOf(PIPELINE).orElseThrow();
                String newHolder = TwoMemberCluster.NODE_A.equals(driver)
                        ? TwoMemberCluster.NODE_B : TwoMemberCluster.NODE_A;
                ControlPlane survivor = cluster.memberOtherThan(driver);

                cluster.processCarrying(driver).kill();

                Await.until("the failed pipeline's claim to change hands", TAKEOVER,
                        () -> survivor.pipelineControllerOf(PIPELINE).filter(newHolder::equals).isPresent(),
                        () -> "controller = " + survivor.pipelineControllerOf(PIPELINE));
                Await.until("the new holder to publish its own FAILED observation", TAKEOVER,
                        () -> survivor.observedAgeMillis(PIPELINE).filter(age -> age < 1_000).isPresent(),
                        () -> "observation age = " + survivor.observedAgeMillis(PIPELINE));

                assertThat(survivor.state(PIPELINE)).contains(PipelineState.FAILED);
                assertThat(survivor.executionGenerationOf(PIPELINE))
                        .as("the failure preceded the handover, so the new holder must not submit a run")
                        .contains(failedExecution);
            }
        }
    }

    private static Map<String, String> resources(Path source, Path target) {
        return resources(source, target, "");
    }

    private static Map<String, String> resources(Path source, Path target, String targetSettings) {
        Map<String, String> resources = new LinkedHashMap<>();
        resources.put(SOURCE + ".tap.yml", """
                version: tapstate/v1
                kind: source
                id: %s
                connector: %s
                config: { uri: "%s" }
                mode: cdc
                tables: [ orders ]
                """.formatted(SOURCE, E2eConnectorJar.CONNECTOR_ID, source));
        resources.put(TARGET + ".tap.yml", """
                version: tapstate/v1
                kind: source
                id: %s
                connector: %s
                config: { uri: "%s", fail_writes: true%s }
                """.formatted(TARGET, E2eConnectorJar.CONNECTOR_ID, target, targetSettings));
        resources.put(PIPELINE + ".tap.yml", """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: %s
                settings: { read_mode: snapshot_only }
                transforms:
                  - { id: snapshot_rows, from: [orders], type: filter, expr: "op == 'r'" }
                serve:
                  from: snapshot_rows
                  sync:
                    - source: %s
                """.formatted(PIPELINE, SOURCE, TARGET));
        return resources;
    }
}
