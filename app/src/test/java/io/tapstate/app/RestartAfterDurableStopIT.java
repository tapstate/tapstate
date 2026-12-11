package io.tapstate.app;

import io.tapstate.core.lifecycle.CasOutcome;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.StateStore.StopReservations;
import io.tapstate.spi.store.StopReservation;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.testsupport.RequiresDocker;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@RequiresDocker
class RestartAfterDurableStopIT {
    private static final String PIPELINE = "restart_stop";
    private static final Duration BUDGET = Duration.ofSeconds(20);

    @Container
    private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));

    @TempDir
    private Path work;

    @Test
    void aReplacementClaimWaitsForTheRetainedStopBeforeAllocatingExecution() {
        var storage = NativeAppStorage.create(MONGO, "restart_stop", StorageBinding.Mode.OP, "restart-stop");
        var pipeline = new PipelineResource(PIPELINE, null, List.of(), null, null, null, null, null);
        var desired = new DesiredState(PIPELINE, PipelineState.STOPPED, CanonicalHash.of(pipeline));
        PipelineIntentScope scope;
        StopReservation reservation;
        try (var original = start(storage)) {
            var root = original.getBean(StorageRoot.class);
            var configuration = root.runtime().requireConfiguration();
            var bound = root.runtime().current().orElseThrow();
            configuration.artifacts().create(pipeline);
            var business = bound.preparation().businessScope();
            var generation = configuration.pipelineStates().read(PIPELINE).orElseThrow().stateGeneration();
            scope = new PipelineIntentScope(business.clusterId(), business.bindingVersion(), business.cacheIncarnation(),
                    PIPELINE, generation);
            var child = NativeAppStorage.business(original);
            child.getBean(PipelineFirstStatePreparer.class).prepare(scope);
            var ownership = child.getBean(PipelineActuationOwnership.class);
            var permit = await().atMost(BUDGET).until(() -> ownership.permit(scope), PipelineActuationOwnership.Permit::granted);
            var execution = ownership.beginExecution(scope, WorkloadClaimFence.from(permit.claim()));
            assertThat(execution.allowed()).isTrue();
            var states = (StopReservations) bound.cache().pipelineStates(scope, execution.claimFence(), bound::requireBusiness);
            var before = states.readStop(PIPELINE);
            reservation = new StopReservation(
                    new StopReservation.StopPermit(1, before.checkpoint().epoch() + 1, UUID.randomUUID()),
                    new StopReservation.Subject(null, scope, execution.claimFence()), null, false);
            // Keep the reservation across shutdown by publishing its matching intent only after takeover.
            assertThat(states.reserveStop(PIPELINE, before, reservation)).isInstanceOf(CasOutcome.Applied.class);
            assertThat(configuration.intents().loadForActuation(PIPELINE)).isEmpty();
        }

        try (var restarted = start(storage)) {
            var root = restarted.getBean(StorageRoot.class);
            var intents = root.runtime().requireConfiguration().intents();
            var states = (StopReservations) root.runtime().current().orElseThrow().cache().pipelineStates(scope);
            var ownership = NativeAppStorage.business(restarted).getBean(PipelineActuationOwnership.class);
            var takeover = await().atMost(BUDGET).until(() -> ownership.permit(scope), PipelineActuationOwnership.Permit::granted);
            var successor = WorkloadClaimFence.from(takeover.claim());
            assertThat(successor.claimGeneration()).isGreaterThan(reservation.subject().execution().claimGeneration());
            assertThat(ownership.proveClaim(scope, successor)).isTrue();
            assertThat(states.readStop(PIPELINE).reservation()).isEqualTo(reservation);
            assertThat(ownership.beginExecution(scope, successor).allowed()).as("execution while the original STOP is retained").isFalse();
            assertThat(states.readStop(PIPELINE).reservation()).isEqualTo(reservation);

            var expected = new PipelineIntentSnapshot(scope, reservation.permit().intentRevision(), desired);
            var ready = StateDatabaseModeBoundaryIT.awaitRestartPermit(ownership, intents, expected, BUDGET, () -> {
                var reading = states.readStop(PIPELINE);
                if (intents.loadForActuation(PIPELINE).isEmpty()) {
                    assertThat(reading.reservation()).isEqualTo(reservation);
                    assertThat(intents.compareAndSet(scope, 0, desired)).isTrue();
                }
                return reading;
            });
            var settled = states.readStop(PIPELINE);
            assertThat(settled.reservation()).isNull();
            assertThat(settled.checkpoint().epoch()).isEqualTo(reservation.permit().checkpointEpoch() + 1);
            assertThat(StateJson.parse(settled.checkpoint().stateJson())).isEqualTo(PipelineState.STOPPED);
            assertThat(ownership.beginExecution(scope, WorkloadClaimFence.from(ready.claim())).allowed()).isTrue();
        }
    }

    private ConfigurableApplicationContext start(NativeAppStorage storage) {
        return new SpringApplicationBuilder(Bootstrap.class).environment(CloudFixtureEnvironment.isolated()).run(
                "--server.address=127.0.0.1", "--server.port=0", "--tapstate.hz.member-port=0",
                "--tapstate.hz.jet.cooperative-thread-count=2",
                "--tapstate.connectors.plugins-dir=" + work.resolve("plugins"),
                "--tapstate.connectors.seed-dir=" + work.resolve("no-optional-seeds"),
                "--tapstate.store.mongo.uri=" + storage.configurationUri());
    }
}
