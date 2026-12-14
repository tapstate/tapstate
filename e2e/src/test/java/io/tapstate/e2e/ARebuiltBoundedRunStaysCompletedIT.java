package io.tapstate.e2e;

import com.hazelcast.core.Hazelcast;
import com.hazelcast.jet.core.JobStatus;
import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.RequiresDocker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

/** A manual reconciliation pass can detect a replay even if it quickly completes again. */
@RequiresDocker
class ARebuiltBoundedRunStaysCompletedIT {
    private static final String PIPELINE = "bounded_resume";
    private static final String PIPELINE_FILE = "pipeline.tap.yml";
    private static final String TABLE = "orders";

    @Test
    void aCompatibleResumeEditDoesNotReplayTheCompletedReplacement(@TempDir Path directory) throws Exception {
        var source = Files.createDirectory(directory.resolve("source"));
        var target = Files.createDirectory(directory.resolve("target"));
        var holds = new Holds(directory.resolve("holds"));
        var original = Workspaces.pipelineYaml(PIPELINE, "src", "tgt", TABLE)
                .replace("snapshot_and_cdc", "snapshot_only")
                .replace("source: src", "source: [{ id: src, srs: false }]");
        var edited = original.replace("srs: false", "srs: true");
        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage);
                var cache = MongoClients.create(storage.cacheUri()); var files = new FileEndpoints()) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            files.seed(EndpointAddress.uri(source.toString()), TABLE, SeedRows.generated(1));
            holds.read(TABLE);
            var resources = new HashMap<>(Map.of("source.tap.yml", Workspaces.cdcSourceYaml("src", source, List.of(TABLE),
                            Map.of("hold", holds.directory().toString())),
                    "target.tap.yml", Workspaces.targetYaml("tgt", target), PIPELINE_FILE, original));
            control.apply(resources);
            control.discoverSchema("src", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            Await.answered("the original snapshot to be held", () -> holds.holderOfRead(TABLE));
            var jet = Hazelcast.getAllHazelcastInstances().stream()
                    .filter(member -> storage.clusterId().equals(member.getConfig().getClusterName()))
                    .findFirst().orElseThrow().getJet();
            var job = Await.answered("the original Jet job to run", () ->
                    Optional.ofNullable(jet.getJob(PIPELINE)).filter(run -> run.getStatus() == JobStatus.RUNNING));

            control.lifecycle(PIPELINE, LifecycleVerb.PAUSE);
            Await.until("the held snapshot and its Jet job to pause",
                    () -> job.getStatus() == JobStatus.SUSPENDED
                            && control.state(PIPELINE).filter(PipelineState.PAUSED::equals).isPresent(),
                    () -> "Jet=" + job.getStatus() + ", pipeline=" + control.pipelineStatus(PIPELINE));
            resources.put(PIPELINE_FILE, edited);
            control.apply(resources);
            assertThat(server.stopPublishingObservations()).isOne();
            var resume = control.sourceRequest("POST", "/api/pipelines/" + PIPELINE + ":resume", null, null, 200);
            var resumedIntent = (Map<?, ?>) JsonReader.parse(resume.body());
            assertThat(resumedIntent.get("reassemble"))
                    .as("Resume requests reassembly for the edited definition").isEqualTo(true);
            holds.releaseRead(TABLE);

            var checkpoints = SystemCollections.CACHE_PIPELINE_STATE.on(cache.getDatabase(storage.cacheDatabase()));
            var key = new Document("_id", PIPELINE);
            var completed = Await.answered("the rebuilt snapshot to complete", () -> {
                server.publishObservationsOnce();
                return Optional.ofNullable(checkpoints.find(key).first())
                        .filter(row -> "COMPLETED".equals(row.getString("stateJson")));
            });
            var replacement = jet.getJob(PIPELINE);
            assertThat(replacement).as("the completed replacement Jet job").isNotNull();
            assertThat(replacement.getId()).isNotEqualTo(job.getId());
            assertThat(replacement.getStatus()).isEqualTo(JobStatus.COMPLETED);
            assertThat(files.count(EndpointAddress.uri(target.toString()), TABLE)).isOne();

            assertThat(server.publishObservationsOnce()).isOne();
            server.awaitConvergenceIdle();
            assertThat(checkpoints.find(key).first()).as("the next pass must preserve the completed run and epoch")
                    .containsEntry("stateJson", "COMPLETED").containsEntry("epoch", completed.getLong("epoch"));
        }
    }
}
