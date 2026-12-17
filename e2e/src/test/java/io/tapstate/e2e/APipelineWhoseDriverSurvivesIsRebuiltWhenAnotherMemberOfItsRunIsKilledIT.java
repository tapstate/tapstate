package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.DockerGate;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A member carrying part of a pipeline's run is killed while the member driving that pipeline stays, and
 * the pipeline carries on with nobody asking it to.
 *
 * <p>The other failover case kills the driver, and there the run is picked up by whoever inherits the
 * pipeline. Here nothing changes hands: the driver is alive and still holds the pipeline, and what it has
 * to notice is that the run it submitted lost a member it was planned over. The engine ends that run the
 * moment the connection drops -- before the cluster has finished deciding the member is gone -- so at the
 * instant of the death nothing is missing yet; and the committed membership never drops a member at all.
 * A driver that judged the death only by what was committed recorded it as the pipeline's own and left
 * the pipeline failed for a person, which is what a run on two real machines found.
 *
 * <p><b>Which member to kill is read off the cluster.</b> Where each piece of a run goes is not up to this
 * case, and for as long as the membership holds it is the same every time: stopping a pipeline and
 * starting it again puts every piece back where it was, so a restart is no second chance of a split. The
 * case therefore starts pipelines one at a time until a split run shares a driver with another run.
 * Only this pair remains active when the member is killed. The member killed is the other member, and
 * only once a run is known to be on it -- killing a member that carries nothing of the run would pass
 * against any product.
 *
 * <p>A placement is judged only once the cluster's readings of the run have arrived from every member.
 * Each member reports on its own schedule, seconds apart, and a piece on a member that has not reported
 * yet is missing from the answer: read before then, a split run looks carried entirely by its driver.
 *
 * <p><b>Nothing is asked of the product between the kill and the assertions.</b>
 *
 * <p>Only the split pipeline receives a post-kill change. Both issue a CDC heartbeat after validating their
 * saved positions so the idle pipeline can finish recovery if it gets the only permit first.
 */
class APipelineWhoseDriverSurvivesIsRebuiltWhenAnotherMemberOfItsRunIsKilledIT {

    private static final String TABLE = "orders";
    private static final long SEEDED_ROWS = 3;

    /**
     * How many pipelines are tried when finding two on the same driver with a split run.
     * Each brings pieces of its own to be placed, so each is a fresh chance of a split.
     */
    private static final int MOST_PIPELINES = 10;

    /** Bound on the replacement: the cluster has to notice the member is gone, then the run is rebuilt. */
    private static final Duration TAKEOVER = Duration.ofMinutes(3);

    @BeforeAll
    static void requireDocker() {
        DockerGate.require();
    }

    @Test
    void aRunThatLosesAMemberIsReplacedByTheDriverThatDidNotGoAnywhere(@TempDir Path directory)
            throws IOException {
        byte[] connector = Files.readAllBytes(E2eConnectorJar.buildInto(directory));

        try (FileEndpoints files = new FileEndpoints()) {
            try (PreparedNativeStore storage = PreparedNativeStore.create();
                    TwoMemberCluster cluster = TwoMemberCluster.startPrepared(storage);
                    var client = MongoClients.create(storage.cacheUri())) {
                var queue = SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE.on(client.getDatabase(storage.cacheDatabase()));
                cluster.awaitBothMembers();
                ControlPlane control = cluster.first();
                control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);

                // Applied as a whole each time a pipeline is added, the way a workspace is applied.
                Map<String, String> resources = new LinkedHashMap<>();
                var lanes = new ArrayList<Lane>();
                var earlierByDriver = new LinkedHashMap<String, Lane>();
                var settings = Map.of("resume_offsets", "true", "positioned_start_heartbeat", "true");
                Lane sibling = null;
                Split split = null;
                for (int i = 1; i <= MOST_PIPELINES && split == null; i++) {
                    Lane lane = new Lane("kept_driver_pipe_" + i, "kept_driver_src_" + i, "kept_driver_tgt_" + i,
                            Files.createDirectories(directory.resolve("src" + i)),
                            Files.createDirectories(directory.resolve("tgt" + i)));
                    lanes.add(lane);
                    files.seed(lane.sourceAddress(), TABLE, SeedRows.generated(SEEDED_ROWS));
                    var discovery = new LinkedHashMap<String, Object>(settings);
                    discovery.put("uri", lane.source().toString());
                    control.discoverSchema(lane.sourceId(), E2eConnectorJar.CONNECTOR_ID, discovery);
                    resources.put(lane.sourceId() + ".tap.yml",
                            Workspaces.cdcSourceYaml(lane.sourceId(), lane.source(), List.of(TABLE), settings));
                    resources.put(lane.targetId() + ".tap.yml", Workspaces.targetYaml(lane.targetId(), lane.target()));
                    resources.put(lane.pipeline() + ".tap.yml",
                            Workspaces.pipelineYaml(lane.pipeline(), lane.sourceId(), lane.targetId(), TABLE));
                    control.apply(resources);
                    control.lifecycle(lane.pipeline(), LifecycleVerb.START);
                    awaitRunningAndMeasuredEverywhere(control, files, lane);
                    String owner = control.pipelineControllerOf(lane.pipeline()).orElseThrow();
                    var earlier = earlierByDriver.putIfAbsent(owner, lane);
                    if (earlier != null) {
                        split = aSplitRun(control, lane, owner);
                        sibling = earlier;
                    }
                }
                assertThat(split)
                        .describedAs("none of the %d candidates added a split run to a driver already running "
                                + "another pipeline", MOST_PIPELINES)
                        .isNotNull();

                Split chosen = split;
                Lane lane = chosen.lane();
                Lane idle = sibling;
                for (var extra : lanes) {
                    if (!extra.equals(idle) && !extra.equals(lane)) {
                        control.stop(extra.pipeline(), false);
                        Await.until(extra.pipeline() + " to stop before the member kill", Duration.ofMinutes(1),
                                () -> control.state(extra.pipeline()).filter(PipelineState.STOPPED::equals).isPresent(),
                                () -> String.valueOf(control.state(extra.pipeline())));
                    }
                }
                ControlPlane driver = cluster.memberOtherThan(chosen.victim());
                long generationBefore = driver.executionGenerationOf(lane.pipeline()).orElseThrow();
                long idleGenerationBefore = driver.executionGenerationOf(idle.pipeline()).orElseThrow();
                var recoveryPair = new Document("scope.pipelineId", new Document("$in", List.of(lane.pipeline(), idle.pipeline())))
                        .append("state", "RECOVERED").append("cause", "MEMBER_LOSS").append("attempts", 1);
                cluster.processCarrying(chosen.victim()).kill();

                // Nothing is asked of the product from here until the assertions below.
                long rowsAtTheKill = files.count(lane.targetAddress(), TABLE);
                files.cdc(lane.sourceAddress(), TABLE, CdcOp.INSERT, 1);

                Await.until("a change made after the kill to reach " + lane.pipeline() + "'s target, which "
                                + "only a replaced run can carry", TAKEOVER,
                        () -> files.count(lane.targetAddress(), TABLE) > rowsAtTheKill
                                && queue.countDocuments(recoveryPair) == 2,
                        () -> "rows at target = " + files.count(lane.targetAddress(), TABLE)
                                + ", was " + rowsAtTheKill + " when " + chosen.victim() + " was killed; the "
                                + "pipeline is " + driver.state(lane.pipeline()) + " and is driven by "
                                + driver.pipelineControllerOf(lane.pipeline()) + "; recovered items = "
                                + queue.countDocuments(recoveryPair));

                PipelineContinuesOnSurvivingMemberIT.assertRunningAgain(() -> driver.state(lane.pipeline()));
                assertThat(driver.pipelineControllerOf(lane.pipeline()))
                        .describedAs("the member driving it never went anywhere, so the pipeline did not change "
                                + "hands: this is the driver replacing its own run, not an heir picking one up")
                        .contains(chosen.driver());
                assertThat(driver.executionGenerationOf(lane.pipeline()))
                        .describedAs("the dead run was replaced by exactly one new execution")
                        .contains(generationBefore + 1);
                assertThat(driver.executionGenerationOf(idle.pipeline())).contains(idleGenerationBefore + 1);
                assertThat(driver.pipelineControllerOf(idle.pipeline())).contains(chosen.driver());
                assertThat(files.count(idle.targetAddress(), TABLE)).isEqualTo(SEEDED_ROWS);
                assertThat(rowsAtTheKill).isEqualTo(SEEDED_ROWS);
                assertThat(files.count(lane.targetAddress(), TABLE)).isEqualTo(rowsAtTheKill + 1);
            }
        }
    }

    private static void awaitRunningAndMeasuredEverywhere(ControlPlane control, FileEndpoints files, Lane lane) {
        Await.until(lane.pipeline() + " to reach " + PipelineState.RUNNING, Duration.ofMinutes(1),
                () -> control.state(lane.pipeline()).filter(PipelineState.RUNNING::equals).isPresent(),
                () -> String.valueOf(control.state(lane.pipeline())));
        Await.until("the seeded rows of " + lane.pipeline() + " to cross", Duration.ofMinutes(1),
                () -> files.count(lane.targetAddress(), TABLE) >= SEEDED_ROWS,
                () -> "rows at target = " + files.count(lane.targetAddress(), TABLE));
        List<String> everyMember = control.clusterMembers().stream().map(ClusterMemberFacts::memberUuid).toList();
        Await.until("the cluster's readings of " + lane.pipeline() + "'s run to arrive from every member",
                Duration.ofMinutes(1),
                () -> control.membersMeasuring(lane.pipeline()).containsAll(everyMember),
                () -> "measured from " + control.membersMeasuring(lane.pipeline()) + " of " + everyMember);
        Await.until("the cluster to say where " + lane.pipeline() + "'s run is placed", Duration.ofMinutes(1),
                () -> !control.membersCarryingPartOf(lane.pipeline()).isEmpty(),
                () -> "carried by " + control.membersCarryingPartOf(lane.pipeline()));
    }

    /** This pipeline, when its run has a piece on a member other than the one driving it; null otherwise. */
    private static Split aSplitRun(ControlPlane control, Lane lane, String driver) {
        Set<String> others = new TreeSet<>(control.membersCarryingPartOf(lane.pipeline()));
        others.remove(driver);
        return others.isEmpty() ? null : new Split(lane, driver, others.iterator().next());
    }

    private record Lane(String pipeline, String sourceId, String targetId, Path source, Path target) {
        EndpointAddress sourceAddress() {
            return EndpointAddress.uri(source.toString());
        }

        EndpointAddress targetAddress() {
            return EndpointAddress.uri(target.toString());
        }
    }

    private record Split(Lane lane, String driver, String victim) {
    }
}
