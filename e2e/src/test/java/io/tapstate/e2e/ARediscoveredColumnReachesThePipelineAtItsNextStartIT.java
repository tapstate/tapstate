package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.DockerGate;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A column that appears in a source reaches the pipeline the next time it is started, and the target it
 * creates is built to include it.
 *
 * <p>A pipeline holds its own copy of what discovery found for each table it reads, and what it publishes
 * is worked forward from that copy - including the table its sink is created to. What the copy buys is
 * that the shape does not move under a run that is already using it: a run holds the version it was
 * assembled from and re-reads none of them. It is <b>not</b> that the pipeline stops seeing its source.
 * Taking the copy only once would freeze a pipeline on the shape its first ever start happened to find,
 * and every later start would build a target missing columns the source has had for months, with the
 * operator's only way out being to delete the pipeline and write it again.
 *
 * <p><b>The target's header is the witness, and the choice is the whole difficulty of this case.</b> The
 * rows are not: a row carries whatever the connector read, so a new column arriving in the data says
 * nothing about which model the pipeline was assembled from. A header does - this connector writes the
 * resolved target model's fields when the product supplies one - and it is the observation a document
 * target cannot offer, because a document has no column a row did not fill.
 *
 * <p><b>Every run's write is made observable rather than assumed.</b> The target file is removed before
 * each start and the case waits for it to come back, so the header being read is the one this run wrote;
 * stopping purges the resume position so the next start snapshots again rather than tailing from where
 * the last one ended and writing nothing. The first run is the control: without it, a header carrying the
 * new column proves nothing, because nobody showed it was ever absent.
 */
class ARediscoveredColumnReachesThePipelineAtItsNextStartIT {

    private static final String SOURCE_ID = "src_file";
    private static final String PIPELINE_ID = "e2e_copy_follows_the_source";
    private static final String TABLE = "orders";

    @TempDir
    private Path connectorJars;

    @TempDir
    private Path sourceDirectory;

    @TempDir
    private Path targetDirectory;

    @TempDir
    private Path peerDirectory;

    private Path connectorJar;
    private String previousConnectorsDir;

    @BeforeAll
    static void requireDocker() {
        DockerGate.require();
    }

    @BeforeEach
    void publishTheConnectorJar() {
        connectorJar = E2eConnectorJar.buildInto(connectorJars);
        previousConnectorsDir = System.setProperty("tapstate.e2e.connectors-dir", connectorJars.toString());
    }

    @AfterEach
    void restoreTheConnectorsDirectory() {
        if (previousConnectorsDir == null) {
            System.clearProperty("tapstate.e2e.connectors-dir");
        } else {
            System.setProperty("tapstate.e2e.connectors-dir", previousConnectorsDir);
        }
    }

    @Test
    void aColumnThatAppearsInTheSourceIsInTheTargetTheNextRunCreates() {
        writeOrders("id,amount\n1,12\n");

        try (PreparedNativeStore storage = PreparedNativeStore.create();
                ServerHandle server = InProcessServer.startPrepared(storage)) {
            ControlPlane control = startAndClearTwoColumnPipeline(storage, server);

            // The world moves: the table comes back from discovery carrying a column it did not have.
            writeOrders("id,amount,note\n1,12,hello\n");
            discover(control);

            runOnce(control, "1,12,hello");
            assertThat(targetHeader())
                    .as("the next run builds its target from what the source holds now")
                    .containsExactly("id", "amount", "note");
        }
    }

    @Test
    void cancellingThePreparedRestartReportsFencingBeforeAnyRowReachesTheTarget() throws Exception {
        writeOrders("id,amount\n1,12\n");
        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage)) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            server.deferSourceLogReconciliation();
            configure(control, Map.of());
            runOnce(control, "1,12");
            writeOrders("id,amount,note\n1,12,hello\n");
            discover(control);
            removeTargetFile();
            try (var cancellation = server.cancelNextRegisteredSnapshot()) {
                control.lifecycle(PIPELINE_ID, LifecycleVerb.START);
                Await.until("the cancelled restart to report its failure",
                        () -> control.state(PIPELINE_ID).filter(PipelineState.FAILED::equals).isPresent(),
                        () -> control.pipelineStatus(PIPELINE_ID).toString());
                assertThat(control.failureCode(PIPELINE_ID)).contains(io.tapstate.spi.store.IoError.PIPELINE_INTENT_FENCED.code());
                assertThat(targetFile()).doesNotExist();
            }
        }
    }

    @Test
    void clearingStateAlsoRecreatesTheTargetWhenTheColumnsStayTheSame() {
        writeOrders("id,amount\n1,12\n");
        try (PreparedNativeStore storage = PreparedNativeStore.create();
                ServerHandle server = InProcessServer.startPrepared(storage)) {
            ControlPlane control = startAndClearTwoColumnPipeline(storage, server);

            runOnce(control, "1,12");
            assertThat(targetHeader()).containsExactly("id", "amount");
        }
    }

    @Test
    void aClearedReaderCanReplaceAnIdleSourceOwnedLogAfterRediscovery() throws IOException {
        writeOrders("id,amount\n1,12\n");
        try (PreparedNativeStore storage = PreparedNativeStore.create();
                ServerHandle server = InProcessServer.startPrepared(storage)) {
            ControlPlane control = configure(storage, server, Map.of());
            // Wait for the Source to own the log before there is any Pipeline demand.
            Await.until("Source-owned log checkpoint",
                    () -> "RUNNING".equals(control.srsDetails(SOURCE_ID, "").get("logState")),
                    () -> control.srsDetails(SOURCE_ID, "").toString());
            try (var client = MongoClients.create(storage.cacheUri())) {
                var chains = client.getDatabase(storage.cacheDatabase()).getCollection("srs_chains");
                var key = new Document("captureId", control.srsDetails(SOURCE_ID, "").get("capture"));
                var original = chains.find(key).first();
                assertThat(original).isNotNull();
                var epoch = original.getLong("epoch");
                key.append("_id", original.get("_id"));
                runOnce(control, "1,12");
                assertThat(targetHeader()).containsExactly("id", "amount");
                assertThat(control.srsDetails(SOURCE_ID, "")).containsEntry("logState", "RUNNING");
                assertThat(chains.find(key).first()).containsEntry("epoch", epoch);
                writeOrders("id,amount,note\n1,12,hello\n");
                discover(control);
                runOnce(control, "1,12,hello");
                assertThat(Files.readAllLines(targetFile())).containsExactly("id,amount,note", "1,12,hello");
                assertThat(chains.find(key).first()).containsEntry("epoch", epoch + 1);
            }
        }
    }

    @Test
    void rediscoveryKeepsTheLogOfARunningPeer() throws IOException {
        writeOrders("id,amount\n1,12\n");
        try (PreparedNativeStore storage = PreparedNativeStore.create();
                ServerHandle server = InProcessServer.startPrepared(storage);
                var client = MongoClients.create(storage.cacheUri())) {
            ControlPlane control = configure(storage, server, Map.of(
                    "peer_target.tap.yml", target("peer_target", peerDirectory),
                    "peer.tap.yml", pipeline("peer", "peer_target")));
            control.lifecycle("peer", LifecycleVerb.START);
            Await.until("peer has confirmed its snapshot",
                    () -> control.durablePosition("peer", TABLE).isPresent(),
                    () -> control.state("peer").toString());
            var chains = client.getDatabase(storage.cacheDatabase()).getCollection("srs_chains");
            var key = new Document("captureId", control.srsDetails(SOURCE_ID, "").get("capture"));
            var original = chains.find(key).first();
            assertThat(original).isNotNull();
            runOnce(control, "1,12");
            writeOrders("id,amount,note\n1,12,hello\n");
            discover(control);
            removeTargetFile();
            control.lifecycle(PIPELINE_ID, LifecycleVerb.START);
            Await.until("only the incompatible reader fails",
                    () -> control.state(PIPELINE_ID).filter(PipelineState.FAILED::equals).isPresent(),
                    () -> control.state(PIPELINE_ID).toString());
            assertThat(control.failureCode(PIPELINE_ID))
                    .contains(io.tapstate.spi.store.IoError.SRS_FULL_PREPARATION_UNPROVEN.code());
            assertThat(targetFile()).doesNotExist();
            assertThat(control.state("peer")).contains(PipelineState.RUNNING);
            assertThat(chains.find(key).first()).containsEntry("_id", original.get("_id"))
                    .containsEntry("epoch", original.get("epoch")).containsEntry("captureFence", original.get("captureFence"));
            assertThat(Files.readAllLines(peerDirectory.resolve("orders.csv"))).containsExactly("id,amount", "1,12");
        }
    }

    private ControlPlane configure(PreparedNativeStore storage, ServerHandle server, Map<String, String> peers) {
        ControlPlane control = new ControlPlane(server.baseUrl());
        storage.loginAndAwaitBusiness(control);
        configure(control, peers);
        return control;
    }

    private void configure(ControlPlane control, Map<String, String> peers) {
        control.registerConnector(E2eConnectorJar.CONNECTOR_ID, read(connectorJar));
        var resources = new LinkedHashMap<>(peers);
        resources.put("src_file.tap.yml", source());
        resources.put("tgt_file.tap.yml", target("tgt_file", targetDirectory));
        resources.put("pipeline.tap.yml", pipeline(PIPELINE_ID, "tgt_file"));
        control.apply(resources);
        discover(control);

        // Applied is not running: the display projection must distinguish the
        // unstarted artifact without inventing a runtime observation.
        assertThat(control.pipelineStatus(PIPELINE_ID))
                .containsEntry("displayState", "NOT_STARTED")
                .containsEntry("hasArtifact", true)
                .doesNotContainKey("observedState");
    }

    private ControlPlane startAndClearTwoColumnPipeline(PreparedNativeStore storage, ServerHandle server) {
        ControlPlane control = configure(storage, server, Map.of());
        // Establish the two-column target before clearing the first run's state.
        runOnce(control, "1,12");
        assertThat(targetHeader()).containsExactly("id", "amount");
        return control;
    }

    /** Runs the pipeline once over a target that was not there, so the file read after it is this run's. */
    private void runOnce(ControlPlane control, String expectedRow) {
        removeTargetFile();
        control.lifecycle(PIPELINE_ID, LifecycleVerb.START);
        Await.until("the run writes the expected target row",
                () -> targetRows().equals(List.of(expectedRow)),
                () -> Files.exists(targetFile()) ? "target rows " + targetRows() : "the target file is still absent");
        control.stop(PIPELINE_ID, true);
        Await.until("the pipeline has stopped",
                () -> control.state(PIPELINE_ID).filter(PipelineState.STOPPED::equals).isPresent(),
                () -> String.valueOf(control.state(PIPELINE_ID)));
        assertThat(targetRows()).containsExactly(expectedRow);
    }

    private List<String> targetRows() {
        return Files.exists(targetFile()) ? targetLines().stream().skip(1).toList() : List.of();
    }

    private void discover(ControlPlane control) {
        control.discoverSchema(
                SOURCE_ID, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", sourceDirectory.toString()));
    }

    /** The columns the target file declares, which is the model the sink was created to. */
    private List<String> targetHeader() {
        List<String> lines = targetLines();
        return lines.isEmpty() ? List.of() : List.of(lines.get(0).split(",", -1));
    }

    private List<String> targetLines() {
        try {
            return Files.readAllLines(targetFile());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private Path targetFile() {
        return targetDirectory.resolve(TABLE + ".csv");
    }

    private void removeTargetFile() {
        try {
            Files.deleteIfExists(targetFile());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private String source() {
        return """
                version: tapstate/v1
                kind: source
                id: src_file
                connector: e2e_file
                config: { uri: "%s" }
                mode: cdc
                tables: [ orders ]
                """.formatted(sourceDirectory);
    }

    private String target(String id, Path directory) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: e2e_file
                config: { uri: "%s" }
                """.formatted(id, directory);
    }

    private String pipeline(String id, String target) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: src_file
                settings: { read_mode: snapshot_and_cdc }
                serve:
                  from: orders
                  sync:
                    - source: %s
                """.formatted(id, target);
    }

    private void writeOrders(String rows) {
        FileEndpoints.replaceTable(sourceDirectory.resolve(TABLE + ".csv"), rows);
    }

    private static byte[] read(Path file) {
        try {
            return Files.readAllBytes(file);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
