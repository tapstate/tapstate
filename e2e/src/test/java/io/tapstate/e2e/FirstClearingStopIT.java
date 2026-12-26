package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.PipelineSourceConfig;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.runtime.srs.CaptureError;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelinePreparation;
import io.tapstate.spi.store.SrsConsumerId;
import io.tapstate.testsupport.DockerGate;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

/** The declarative harness cannot stage a rejected first intent before runtime preparation. */
class FirstClearingStopIT {
    private static final String PIPELINE = "first_clear";
    private static final String TABLE = "orders";
    private static final String CONNECTOR = E2eConnectorJar.BROWSABLE_CONNECTOR_ID;

    private record RejectedFirstStart(Path plugins, EndpointAddress target, byte[] jar, PipelineIntentScope scope) {}

    @Test
    void aRejectedFirstSharedStartDoesNotBlockFreshCdcReaders(@TempDir Path directory) throws Exception {
        DockerGate.require();
        var input = Files.createDirectory(directory.resolve("input"));
        var output = Files.createDirectory(directory.resolve("output"));
        for (var table : List.of(TABLE, "items")) {
            FileEndpoints.replaceTable(input.resolve(table + ".csv"), "id,seq\n1,1\n");
        }
        try (var storage = PreparedNativeStore.create(); var server = Tiers.IN_PROCESS.launch(storage);
                var documents = new NativeSrsDocuments(storage)) {
            var control = login(storage, server);
            ((InProcessServer) server).deferSourceLogReconciliation();
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            var source = Workspaces.cdcSourceYaml("input", input, List.of(TABLE, "items"), Map.of());
            var target = Workspaces.targetYaml("output", output);
            control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target,
                    PIPELINE + ".tap.yml", sharedCdc(PIPELINE, TABLE, Instant.now().minusSeconds(120).toString())));
            control.discoverSchema("input", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", input.toString()));
            assertThat(documents.miningChainIds()).isEmpty();
            assertThat(startCdc(control, PIPELINE)).isEqualTo(CaptureError.START_FROM_OUTSIDE_WINDOW.code());
            control.stop(PIPELINE, true);
            Await.until("the failed reader to clear", () -> "CLEARED".equals(control.pipelineStatus(PIPELINE).get("stopState")),
                    () -> control.pipelineStatus(PIPELINE).toString());
            assertCleared(control);

            control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target,
                    PIPELINE + ".tap.yml", sharedCdc(PIPELINE, TABLE, "latest")));
            var retry = startCdc(control, PIPELINE);
            control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target,
                    "peer.tap.yml", sharedCdc("peer", "items", "latest")));
            var peer = startCdc(control, "peer");
            assertThat(List.of(retry, peer)).as("CDC after first shared window rejection: retry, new reader")
                    .containsExactly("CDC_READY", "CDC_READY");
        }
    }

    @Test
    void aNewReaderStartsAfterTheFirstTimestampExpiresAtOpening(@TempDir Path directory) throws Exception {
        DockerGate.require();
        var input = Files.createDirectory(directory.resolve("input"));
        var output = Files.createDirectory(directory.resolve("output"));
        FileEndpoints.replaceTable(input.resolve(TABLE + ".csv"), "id,seq\n1,1\n");
        var staging = ServerHandle.privateStagingDirectory();
        var clock = new OpeningClock();
        try (var storage = PreparedNativeStore.create();
                var context = new org.springframework.boot.builder.SpringApplicationBuilder(io.tapstate.app.Bootstrap.class)
                        .initializers(application -> application.addBeanFactoryPostProcessor(factory -> {
                            ((org.springframework.beans.factory.support.BeanDefinitionRegistry) factory).removeBeanDefinition("clock");
                            factory.registerSingleton("clock", clock);
                        })).run("--server.address=127.0.0.1", "--server.port=0",
                                "--tapstate.store.mongo.enabled=true", "--tapstate.store.mongo.uri=" + storage.configurationUri(),
                                "--tapstate.cluster.id=" + storage.clusterId(), "--tapstate.hz.member-port=0",
                                "--tapstate.hz.jet.cooperative-thread-count=2",
                                "--" + ServerHandle.PLUGINS_DIRECTORY_SETTING + "=" + staging,
                                "--" + ServerHandle.ALSO_ACCEPT_IDS_SETTING + "=" + E2eConnectorJar.CONNECTOR_ID);
                var documents = new NativeSrsDocuments(storage);
                var mongo = MongoClients.create(storage.configurationUri())) {
            var web = (org.springframework.boot.web.server.context.WebServerApplicationContext) context;
            var control = new ControlPlane(java.net.URI.create("http://127.0.0.1:" + web.getWebServer().getPort()));
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            var source = Workspaces.cdcSourceYaml("input", input, List.of(TABLE), Map.of());
            var target = Workspaces.targetYaml("output", output);
            control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target,
                    PIPELINE + ".tap.yml", sharedCdc(PIPELINE, TABLE, clock.requested.toString())));
            control.discoverSchema("input", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", input.toString()));
            assertThat(startCdc(control, PIPELINE)).isEqualTo(CaptureError.START_FROM_OUTSIDE_WINDOW.code());
            assertThat(clock.expiredAtOpening).isTrue();
            assertNoSharedReservation(storage, documents);
            var config = mongo.getDatabase(storage.configurationDatabase());
            assertThat(SystemCollections.CAPTURE_CANCELLATIONS.on(config).countDocuments(new Document("complete", true))).isOne();
            control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target,
                    "peer.tap.yml", sharedCdc("peer", TABLE, "latest")));
            assertThat(startCdc(control, "peer")).isEqualTo("CDC_READY");
            assertThat(documents.miningChainIds()).hasSize(1);
        } finally {
            ServerHandle.discardStagingDirectory(staging);
        }
    }

    // Advance only the opening check. Lease renewal, authentication and the initial preflight keep real time.
    private static final class OpeningClock extends Clock {
        final Instant requested = Instant.now().plusSeconds(3600);
        volatile boolean expiredAtOpening;
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return Clock.system(zone); }
        @Override public Instant instant() {
            if (StackWalker.getInstance().walk(frames -> frames.anyMatch(frame ->
                    frame.getClassName().equals("io.tapstate.app.ScopedPipelineCaptureCoordinator")
                            && frame.getMethodName().equals("requireStartWindow")))) {
                expiredAtOpening = true;
                return requested.plusSeconds(1);
            }
            return Instant.now();
        }
    }

    @Test
    void anotherReaderCanStartAtTheDefaultImmediatelyAfterRejection(@TempDir Path directory) throws Exception {
        DockerGate.require();
        var input = Files.createDirectory(directory.resolve("input"));
        var output = Files.createDirectory(directory.resolve("output"));
        FileEndpoints.replaceTable(input.resolve(TABLE + ".csv"), "id,seq\n1,1\n");
        FileEndpoints.replaceTable(input.resolve("items.csv"), "id,seq\n2,2\n");
        try (var storage = PreparedNativeStore.create(); var server = Tiers.IN_PROCESS.launch(storage);
                var documents = new NativeSrsDocuments(storage); var mongo = MongoClients.create(storage.configurationUri())) {
            var control = login(storage, server);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            var source = Workspaces.cdcSourceYaml("input", input, List.of(TABLE, "items"), Map.of());
            var target = Workspaces.targetYaml("output", output);
            control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target,
                    PIPELINE + ".tap.yml", sharedCdc(PIPELINE, TABLE, Instant.now().minusSeconds(120).toString())));
            control.discoverSchema("input", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", input.toString()));
            assertThat(startCdc(control, PIPELINE)).isEqualTo(CaptureError.START_FROM_OUTSIDE_WINDOW.code());
            var config = mongo.getDatabase(storage.configurationDatabase());
            assertThat(SystemCollections.CAPTURE_PREPARATIONS.on(config).countDocuments()).isZero();
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(config).countDocuments(new Document("ownerKind", "CHAIN"))).isZero();
            assertThat(documents.miningChainIds()).isEmpty();
            var peer = sharedCdc("peer", TABLE, "latest").replace(", start_from: 'latest'", "");
            control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target, "peer.tap.yml", peer));
            assertThat(startCdc(control, "peer")).isEqualTo("CDC_READY");

            // A serving chain still cannot replay a table it has never captured.
            var chains = documents.miningChainIds();
            assertThat(chains).hasSize(1);
            control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target,
                    "added.tap.yml", sharedCdc("added", "items", Instant.now().minusSeconds(120).toString())));
            assertThat(startCdc(control, "added")).isEqualTo(CaptureError.START_FROM_OUTSIDE_WINDOW.code());
            assertThat(documents.miningChainIds()).isEqualTo(chains);
            assertThat(SystemCollections.CAPTURE_PREPARATIONS.on(config).countDocuments()).isOne();
            assertThat(documents.pipelineMembership("added", "input")).isNull();
        }
    }

    @Test
    void aSharedStartOverrideSurvivesRestartAfterClearing(@TempDir Path directory) throws Exception {
        DockerGate.require();
        var input = Files.createDirectory(directory.resolve("input"));
        FileEndpoints.replaceTable(input.resolve("orders.csv"), "id,seq\n1,1\n");
        var source = Workspaces.cdcSourceYaml("input", input);
        var target = Workspaces.targetYaml("output", Files.createDirectory(directory.resolve("output")));
        var prior = sharedCdc(PIPELINE, TABLE, Instant.now().minusSeconds(120).toString());
        try (var storage = PreparedNativeStore.create().retainingConnectorDirectory()) {
            try (var server = Tiers.REAL_PROCESS.launch(storage)) {
                var control = login(storage, server);
                control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
                control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target, PIPELINE + ".tap.yml", prior));
                control.discoverSchema("input", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", input.toString()));
                assertThat(startCdc(control, PIPELINE)).isEqualTo(CaptureError.START_FROM_OUTSIDE_WINDOW.code());
                control.stop(PIPELINE, true);
                Await.until("clearing stop", () -> "CLEARED".equals(control.pipelineStatus(PIPELINE).get("stopState")),
                        () -> control.pipelineStatus(PIPELINE).toString());
                assertCleared(control);
            }
            try (var server = Tiers.REAL_PROCESS.launch(storage)) {
                var control = login(storage, server);
                assertCleared(control);
                control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target,
                        PIPELINE + ".tap.yml", prior.replace("srs: true", "srs: true, start_from: latest")));
                assertThat(startCdc(control, PIPELINE)).isEqualTo("CDC_READY");
            }
        }
    }

    @Test
    void aTargetEditAloneAllowsTheFirstSharedStartAfterClearing(@TempDir Path directory) throws Exception {
        DockerGate.require();
        var input = Files.createDirectory(directory.resolve("input"));
        var output = Files.createDirectory(directory.resolve("output"));
        FileEndpoints.replaceTable(input.resolve(TABLE + ".csv"), "id,seq\n1,1\n");
        try (var storage = PreparedNativeStore.create(); var server = Tiers.IN_PROCESS.launch(storage);
                var documents = new NativeSrsDocuments(storage)) {
            var control = login(storage, server);
            ((InProcessServer) server).deferSourceLogReconciliation();
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            var source = Workspaces.cdcSourceYaml("input", input);
            var target = Workspaces.targetYaml("output", output);
            control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target,
                    PIPELINE + ".tap.yml", sharedCdc(PIPELINE, TABLE, Instant.now().minusSeconds(120).toString())));
            control.discoverSchema("input", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", input.toString()));
            assertThat(startCdc(control, PIPELINE)).isEqualTo(CaptureError.START_FROM_OUTSIDE_WINDOW.code());

            // Correct the start before clearing so the successor already retains this exact pipeline.
            var pipeline = sharedCdc(PIPELINE, TABLE, "latest");
            control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target, PIPELINE + ".tap.yml", pipeline));
            var pipelineHash = control.contentHash(PIPELINE);
            var sourceHash = control.contentHash("input");
            var targetHash = control.contentHash("output");
            control.stop(PIPELINE, true);
            Await.until("the failed reader to clear", () -> "CLEARED".equals(control.pipelineStatus(PIPELINE).get("stopState")),
                    () -> control.pipelineStatus(PIPELINE).toString());
            assertCleared(control);
            assertThat(documents.miningChainIds()).isEmpty();

            control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target + "metadata: {description: edited-after-clear}\n",
                    PIPELINE + ".tap.yml", pipeline));
            assertThat(control.contentHash(PIPELINE)).isEqualTo(pipelineHash);
            assertThat(control.contentHash("input")).isEqualTo(sourceHash);
            assertThat(control.contentHash("output")).isNotEqualTo(targetHash);
            try (var config = openConfiguration(storage)) {
                var cleared = config.intents().load(PIPELINE).orElseThrow();
                assertThat(cleared.desired().revision()).isEqualTo(pipelineHash);
                assertThat(startCdc(control, PIPELINE)).isEqualTo("CDC_READY");
                assertThat(config.intents().load(PIPELINE).orElseThrow().scope()).isEqualTo(cleared.scope());
            }
            assertThat(documents.miningChainIds()).hasSize(1);
        }
    }

    @Test
    void anExistingReaderKeepsItsPastStartAndOriginalArtifactOnRestart(@TempDir Path directory) throws Exception {
        DockerGate.require();
        var input = Files.createDirectory(directory.resolve("input"));
        FileEndpoints.replaceTable(input.resolve(TABLE + ".csv"), "id,priority\n1,Low\n");
        try (var storage = PreparedNativeStore.create(); var server = Tiers.IN_PROCESS.launch(storage);
                var documents = new NativeSrsDocuments(storage); var mongo = MongoClients.create(storage.configurationUri())) {
            var control = login(storage, server);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    CdcRecoveryFixture.connectorJar(E2eConnectorJar.buildInto(directory)));
            var source = Workspaces.cdcSourceYaml("input", input);
            var peerTarget = Workspaces.targetYaml("other", Files.createDirectory(directory.resolve("other")));
            control.apply(Map.of("input.tap.yml", source, "other.tap.yml", peerTarget,
                    "peer.tap.yml", sharedCdc("peer", TABLE, "latest").replace("output", "other")));
            control.discoverSchema("input", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", input.toString()));
            assertThat(startCdc(control, "peer")).isEqualTo("CDC_READY");

            // The timestamp is inside the peer's history and remains valid on the retained artifact.
            var target = Workspaces.targetYaml("output", Files.createDirectory(directory.resolve("output")));
            control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target,
                    PIPELINE + ".tap.yml", sharedCdc(PIPELINE, TABLE, Instant.now().toString())));
            assertThat(startCdc(control, PIPELINE)).isEqualTo("CDC_READY");
            var original = documents.miningChainIds();
            assertThat(original).hasSize(1);
            var chain = original.iterator().next();
            var consumer = SrsConsumerId.of(PIPELINE, "input").value();
            CdcRecoveryFixture.change(input, 1, TABLE, "2", "", "High");
            CdcRecoveryFixture.heartbeat(input, 2);
            Await.until("the original reader to acknowledge a handoff position", Duration.ofSeconds(45),
                    () -> documents.consumerOffset(chain, consumer).get("progress", Document.class).get("sinkAcked") != null,
                    () -> documents.consumerOffset(chain, consumer).toString());
            control.stop(PIPELINE, false);
            Await.until("the reader to stop", () -> "STOPPED".equals(control.pipelineStatus(PIPELINE).get("state")),
                    () -> control.pipelineStatus(PIPELINE).toString());

            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildVersionInto(Files.createDirectory(directory.resolve("upgrade")), "2.0")));
            assertThat(startCdc(control, PIPELINE)).isEqualTo("CDC_READY");
            var config = mongo.getDatabase(storage.configurationDatabase());
            assertThat(documents.miningChainIds()).isEqualTo(original);
            assertThat(SystemCollections.CAPTURE_PREPARATIONS.on(config).countDocuments()).isOne();
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(config).countDocuments(new Document("ownerKind", "CHAIN"))).isOne();
        }
    }

    @Test
    void clearingDoesNotAuthorizeChangingTheSharedArtifactAlongWithTheStartTime(@TempDir Path directory) throws Exception {
        DockerGate.require();
        var input = Files.createDirectory(directory.resolve("input"));
        FileEndpoints.replaceTable(input.resolve(TABLE + ".csv"), "id,seq\n1,1\n");
        try (var storage = PreparedNativeStore.create(); var server = Tiers.IN_PROCESS.launch(storage);
                var documents = new NativeSrsDocuments(storage); var mongo = MongoClients.create(storage.configurationUri())) {
            var control = login(storage, server);
            ((InProcessServer) server).deferSourceLogReconciliation();
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            var source = Workspaces.cdcSourceYaml("input", input);
            var target = Workspaces.targetYaml("output", Files.createDirectory(directory.resolve("output")));
            control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target,
                    PIPELINE + ".tap.yml", sharedCdc(PIPELINE, TABLE, Instant.now().minusSeconds(120).toString())));
            control.discoverSchema("input", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", input.toString()));
            assertThat(startCdc(control, PIPELINE)).isEqualTo(CaptureError.START_FROM_OUTSIDE_WINDOW.code());
            control.stop(PIPELINE, true);
            Await.until("the failed reader to clear", () -> "CLEARED".equals(control.pipelineStatus(PIPELINE).get("stopState")),
                    () -> control.pipelineStatus(PIPELINE).toString());
            assertCleared(control);
            assertNoSharedReservation(storage, documents);

            // The peer retains the original artifact. A cleared reader cannot open a second log.
            control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target,
                    "peer.tap.yml", sharedCdc("peer", TABLE, "latest")));
            assertThat(startCdc(control, "peer")).isEqualTo("CDC_READY");
            var original = documents.miningChainIds();
            assertThat(original).hasSize(1);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildVersionInto(Files.createDirectory(directory.resolve("upgrade")), "2.0")));
            control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target,
                    PIPELINE + ".tap.yml", sharedCdc(PIPELINE, TABLE, "latest")));
            var result = startInClearedGeneration(storage, control);
            assertThat(result).as("shared chains %s", documents.miningChainIds())
                    .isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT.code());
            assertThat(documents.miningChainIds()).isEqualTo(original);
            var config = mongo.getDatabase(storage.configurationDatabase());
            assertThat(SystemCollections.CAPTURE_PREPARATIONS.on(config).countDocuments()).isOne();
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(config).countDocuments(new Document("ownerKind", "CHAIN"))).isOne();
        }
    }

    @Test
    void clearingDoesNotAuthorizeRemovingNodeSettingsAlongWithTheStartTime(@TempDir Path directory) throws Exception {
        startAfterClear(directory, Edit.REMOVE_NODE_SETTING, false);
    }

    @Test
    void clearingDoesNotAuthorizeChangingATargetAlongWithTheStartTime(@TempDir Path directory) throws Exception {
        startAfterClear(directory, Edit.CHANGE_TARGET, false);
    }

    @Test
    void httpStartRebuildsAfterRemovingNodeSettingsAndChangingStartTime(@TempDir Path directory) throws Exception {
        startAfterClear(directory, Edit.REMOVE_NODE_SETTING, true);
    }

    @Test
    void httpStartRebuildsAfterChangingTargetAndStartTime(@TempDir Path directory) throws Exception {
        startAfterClear(directory, Edit.CHANGE_TARGET, true);
    }

    @Test
    void clearingAllowsOnlyTheStartTimeToChangeInTheSameGeneration(@TempDir Path directory) throws Exception {
        startAfterClear(directory, Edit.START_ONLY, false);
    }

    private enum Edit { START_ONLY, REMOVE_NODE_SETTING, CHANGE_TARGET }

    private static void startAfterClear(Path directory, Edit edit, boolean httpStart) throws Exception {
        boolean removeNodeSetting = edit == Edit.REMOVE_NODE_SETTING;
        DockerGate.require();
        var input = Files.createDirectory(directory.resolve("input"));
        var output = Files.createDirectory(directory.resolve("output"));
        FileEndpoints.replaceTable(input.resolve(TABLE + ".csv"), "id,seq\n1,1\n");
        try (var storage = PreparedNativeStore.create(); var server = Tiers.IN_PROCESS.launch(storage);
                var documents = new NativeSrsDocuments(storage)) {
            var control = login(storage, server);
            ((InProcessServer) server).deferSourceLogReconciliation();
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            var source = Workspaces.cdcSourceYaml("input", input);
            if (removeNodeSetting) source = source.replace("config: {", "config: { preImage: false,");
            var target = Workspaces.targetYaml("output", output);
            var prior = sharedCdc(PIPELINE, TABLE, Instant.now().minusSeconds(120).toString());
            if (removeNodeSetting) prior = prior.replace("srs: true", "srs: true, nodeConfig: {preImage: false}");
            control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target, PIPELINE + ".tap.yml", prior));
            control.discoverSchema("input", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", input.toString()));
            var parser = new DslParser();
            var original = (PipelineResource) parser.parse(control.artifact(PIPELINE).orElseThrow().canonicalForm());
            if (removeNodeSetting) assertThat(original.sourceReference("input").nodeConfig()).containsEntry("preImage", false);
            var sourceHash = control.contentHash("input");
            var targetHash = control.contentHash("output");
            assertThat(startCdc(control, PIPELINE)).isEqualTo(CaptureError.START_FROM_OUTSIDE_WINDOW.code());
            control.stop(PIPELINE, true);
            Await.until("the failed reader to clear", () -> "CLEARED".equals(control.pipelineStatus(PIPELINE).get("stopState")),
                    () -> control.pipelineStatus(PIPELINE).toString());
            assertCleared(control);
            // Change the dependency hash while retaining the connection required by the target's own notes.
            if (edit == Edit.CHANGE_TARGET) target += "metadata: {description: edited-after-clear}\n";
            control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target,
                    PIPELINE + ".tap.yml", sharedCdc(PIPELINE, TABLE, "latest")));
            var edited = (PipelineResource) parser.parse(control.artifact(PIPELINE).orElseThrow().canonicalForm());
            assertThat(edited.sourceReference("input").nodeConfig()).isEmpty();
            assertThat(control.contentHash("input")).isEqualTo(sourceHash);
            if (edit == Edit.CHANGE_TARGET) assertThat(control.contentHash("output")).isNotEqualTo(targetHash);
            else assertThat(control.contentHash("output")).isEqualTo(targetHash);
            assertNoSharedReservation(storage, documents);
            if (httpStart) {
                // HTTP Start rebuilds an edited cleared definition against the new inputs.
                try (var config = openConfiguration(storage)) {
                    var cleared = config.intents().load(PIPELINE).orElseThrow();
                    assertThat(startCdc(control, PIPELINE)).isEqualTo("CDC_READY");
                    var started = config.intents().load(PIPELINE).orElseThrow();
                    assertThat(started.scope().stateGeneration()).isEqualTo(cleared.scope().stateGeneration() + 1);
                    assertThat(started.desired().revision()).isEqualTo(control.contentHash(PIPELINE));
                    assertThat(config.pipelineStates().read(PIPELINE).orElseThrow().stateGeneration())
                            .isEqualTo(started.scope().stateGeneration());
                    assertThat(documents.miningChainIds()).hasSize(1);
                }
                return;
            }
            if (edit == Edit.START_ONLY) {
                assertThat(startInClearedGeneration(storage, control)).isEqualTo("CDC_READY");
                assertThat(documents.miningChainIds()).hasSize(1);
                return;
            }
            assertThat(startInClearedGeneration(storage, control)).isEqualTo(IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN.code());
            assertNoSharedReservation(storage, documents);
            if (removeNodeSetting) {
                control.stop(PIPELINE, false);
                Await.until("the failed reader to stop without clearing",
                        () -> "STOPPED".equals(control.pipelineStatus(PIPELINE).get("displayState")),
                        () -> control.pipelineStatus(PIPELINE).toString());
                // Restoring the node setting leaves only the start edit, but the first intent is spent.
                var retry = sharedCdc(PIPELINE, TABLE, "latest").replace("srs: true", "srs: true, nodeConfig: {preImage: false}");
                control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target, PIPELINE + ".tap.yml", retry));
                assertThat(startInClearedGeneration(storage, control)).isEqualTo(IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN.code());
                assertNoSharedReservation(storage, documents);
                control.apply(Map.of("input.tap.yml", source, "output.tap.yml", target, "peer.tap.yml",
                        retry.replace(PIPELINE, "peer")));
                assertThat(startCdc(control, "peer")).isEqualTo("CDC_READY");
            }
        }
    }

    private static void assertNoSharedReservation(PreparedNativeStore storage, NativeSrsDocuments documents) {
        assertThat(documents.miningChainIds()).isEmpty();
        try (var mongo = MongoClients.create(storage.configurationUri())) {
            var config = mongo.getDatabase(storage.configurationDatabase());
            assertThat(SystemCollections.CAPTURE_PREPARATIONS.on(config).countDocuments()).isZero();
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(config).countDocuments(new Document("ownerKind", "CHAIN"))).isZero();
        }
    }

    private static String sharedCdc(String pipeline, String table, String start) {
        return Workspaces.pipelineYaml(pipeline, "input", "output", table)
                .replace("source: input", "source: [{id: input, srs: true}]")
                .replace("snapshot_and_cdc", "cdc_only, start_from: '" + start + "'");
    }

    // An HTTP start after a pipeline edit requests a fresh rebuild. Exercise an accepted
    // non-purging start against the existing clearing proof in the same generation.
    private static String startInClearedGeneration(PreparedNativeStore storage, ControlPlane control) {
        try (var configuration = openConfiguration(storage)) {
            var intents = configuration.intents();
            var stopped = intents.load(PIPELINE).orElseThrow();
            var start = new DesiredState(PIPELINE, PipelineState.RUNNING, control.contentHash(PIPELINE), false);
            assertThat(intents.compareAndSetExplicitStart(stopped.scope(), stopped.intentRevision(), start)).isTrue();
            var outcome = awaitCdc(control, PIPELINE);
            assertThat(intents.load(PIPELINE).orElseThrow().scope()).isEqualTo(stopped.scope());
            return outcome;
        }
    }

    private static String startCdc(ControlPlane control, String id) {
        control.lifecycle(id, LifecycleVerb.START);
        return awaitCdc(control, id);
    }

    private static String awaitCdc(ControlPlane control, String id) {
        return Await.answered("CDC readiness or a reported failure for " + id, Duration.ofSeconds(90), () -> {
            var status = control.pipelineStatus(id);
            if ("FAILED".equals(status.get("displayState")) && status.get("failure") instanceof Map<?, ?> failure)
                return java.util.Optional.of((String) failure.get("code"));
            var progress = cdcProgress(control, id);
            if (progress.get("milestones") instanceof List<?> entries && entries.stream()
                    .anyMatch(row -> "CDC_READY".equals(((Map<?, ?>) row).get("stage"))))
                return java.util.Optional.of("CDC_READY");
            return java.util.Optional.empty();
        });
    }

    private static Map<?, ?> cdcProgress(ControlPlane control, String id) {
        return (Map<?, ?>) JsonReader.parse(control.sourceRequest("GET", "/api/pipelines/" + id + "/run-progress",
                null, null, 200).body());
    }

    @Test
    void aClearingStopAfterARejectedFirstStartAllowsTheNextStart(@TempDir Path directory) throws Exception {
        DockerGate.require();
        try (var storage = PreparedNativeStore.create()) {
            var rejected = rejectFirstStart(storage, directory);
            try (var stopping = Tiers.IN_PROCESS.launch(storage, rejected.plugins())) {
                var control = login(storage, stopping);
                assertThat(control.pipelineStatus(PIPELINE).get("failure")).isInstanceOf(Map.class);
                control.stop(PIPELINE, true);
                Await.until("the production Stop worker to confirm the clear",
                        () -> "CLEARED".equals(control.pipelineStatus(PIPELINE).get("stopState")),
                        () -> control.pipelineStatus(PIPELINE).toString());
                assertCleared(control);
            }
            try (var restarted = Tiers.IN_PROCESS.launch(storage, rejected.plugins()); var mongo = MongoClients.create(storage.cacheUri())) {
                var control = login(storage, restarted);
                assertCleared(control);
                var cache = mongo.getDatabase(storage.cacheDatabase());
                assertThat(SystemCollections.CACHE_PIPELINE_STATE.on(cache).find(new Document("_id", PIPELINE)).first()).isNull();
                assertThat(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(cache).find(
                        new Document("_id.resourceId", PIPELINE).append("_id.resourceType", "PIPELINE_ACTUATION")).first()).isNull();
                control.registerConnector(CONNECTOR, rejected.jar());
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                var files = new FileEndpoints();
                Await.until("the first real run to deliver the source row", () -> {
                    var status = control.pipelineStatus(PIPELINE);
                    if ("FAILED".equals(status.get("displayState"))) throw new AssertionError(status.toString());
                    return files.count(rejected.target(), TABLE) == 1;
                },
                        () -> control.pipelineStatus(PIPELINE).toString());
            }
        }
    }

    @Test
    void aRetainedObservationAloneLeavesTheFirstClearUnproven(@TempDir Path directory) throws Exception {
        DockerGate.require();
        try (var storage = PreparedNativeStore.create(); var mongo = MongoClients.create(storage.cacheUri());
                var configuration = openConfiguration(storage)) {
            var rejected = rejectFirstStart(storage, directory);
            var scope = rejected.scope();
            assertThat(scope.stateGeneration()).isEqualTo(1L);
            var scopeKey = new Document("clusterId", scope.clusterId()).append("bindingVersion", scope.bindingVersion())
                    .append("cacheIncarnation", scope.cacheIncarnation()).append("pipelineId", scope.pipelineId())
                    .append("stateGeneration", scope.stateGeneration());
            var key = new Document("scope", scopeKey).append("epoch", 1L).append("claimGeneration", 1L)
                    .append("executionGeneration", 1L).append("topologyRevision", 1L)
                    .append("node", "retained-node").append("boot", "retained-boot");
            var observation = new Document("_id", key).append("pipelineId", PIPELINE).append("state", "RUNNING")
                    .append("metrics", new Document()).append("snapshot", new Document())
                    .append("positions", new Document()).append("facts", List.of());
            var cache = mongo.getDatabase(storage.cacheDatabase());
            var observations = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(cache);
            observations.insertOne(observation);

            try (var stopping = Tiers.IN_PROCESS.launch(storage, rejected.plugins())) {
                var control = login(storage, stopping);
                control.stop(PIPELINE, true);
                String code = IoError.PIPELINE_CLEAR_UNPROVEN.code();
                var status = Await.answered("the first clearing Stop to settle", () -> {
                    var current = control.pipelineStatus(PIPELINE);
                    return "CLEARED".equals(current.get("stopState"))
                            || current.get("failure") instanceof Map<?, ?> failure && code.equals(failure.get("code"))
                            ? java.util.Optional.of(current) : java.util.Optional.empty();
                });
                assertThat(status).containsEntry("displayState", "FAILED")
                        .extractingByKey("failure").isInstanceOfSatisfying(Map.class,
                                failure -> assertThat(failure).containsEntry("code", code));
                assertThat(configuration.intents().load(PIPELINE).orElseThrow().desired().purgeState()).isTrue();
                assertThat(observations.find(new Document("_id", key)).first()).isEqualTo(observation);
            }
        }
    }

    @Test
    void aClearingStopAfterAPreConsumerSharedStartupFailureAllowsDeletion(@TempDir Path directory) throws Exception {
        DockerGate.require();
        var source = EndpointAddress.uri(Files.createDirectory(directory.resolve("shared-source")).toString());
        var target = EndpointAddress.uri(Files.createDirectory(directory.resolve("shared-target")).toString());
        new FileEndpoints().seed(source, TABLE, SeedRows.generated(1));
        String sharedConnector = E2eConnectorJar.CONNECTOR_ID;
        byte[] jar = Files.readAllBytes(E2eConnectorJar.buildInto(directory));
        var plugins = Files.createDirectory(directory.resolve("shared-plugins"));
        String sourceYaml = sourceDefinition("shared_pre_source", sharedConnector, source)
                + "mode: cdc\ntables: [orders]\n";
        String targetYaml = sourceDefinition("shared_pre_target", sharedConnector, target);
        String pipelineYaml = """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: [ { id: shared_pre_source, srs: true } ]
                settings: { read_mode: snapshot_and_cdc }
                serve:
                  from: orders
                  sync:
                    - source: shared_pre_target
                """.formatted(PIPELINE);
        var parser = new DslParser();
        String chain = PipelineSourceConfig.chain(
                (PipelineResource) parser.parse(pipelineYaml),
                (SourceResource) parser.parse(sourceYaml));
        String captureId = SourceCaptureIdentity.sharedCapture(chain);

        try (var storage = PreparedNativeStore.create();
                var mongo = MongoClients.create(storage.configurationUri());
                var server = Tiers.IN_PROCESS.launch(storage, plugins)) {
            var control = login(storage, server);
            control.registerConnector(sharedConnector, jar);
            control.discoverSchema("shared_pre_source", sharedConnector, source.settings());
            control.apply(Map.of(
                    "shared_pre_source.tap.yml", sourceYaml,
                    "shared_pre_target.tap.yml", targetYaml,
                    PIPELINE + ".tap.yml", pipelineYaml));

            // Fail shared capture issuance before any current-incarnation capture, chain or consumer exists,
            // while connectorBindings.handoff is already PREPARED with the candidate shared chain.
            var bytes = ByteBuffer.allocate(Math.multiplyExact(captureId.length(), 2));
            for (int i = 0; i < captureId.length(); i++) bytes.putChar(captureId.charAt(i));
            String encodedCapture = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes.array());
            var config = mongo.getDatabase(storage.configurationDatabase());
            config.getCollection("capture_preparations").insertOne(
                    new Document("_id", new Document("clusterId", storage.clusterId())
                            .append("bindingVersion", 1L)
                            .append("cacheIncarnation", "prior-incarnation")
                            .append("capture", encodedCapture))
                            .append("formatVersion", 99));

            control.lifecycle(PIPELINE, LifecycleVerb.START);
            Await.until("the shared pipeline startup to enter FAILED before consumer registration",
                    () -> "FAILED".equals(control.pipelineStatus(PIPELINE).get("state")),
                    () -> control.pipelineStatus(PIPELINE).toString());

            var failedStatus = control.pipelineStatus(PIPELINE);
            assertThat(failedStatus.get("failure")).isInstanceOfSatisfying(Map.class, failure -> {
                assertThat(failure).containsEntry("code", IoError.DOCUMENT_UNREADABLE.code());
                assertThat(failure.get("params")).isInstanceOfSatisfying(Map.class, params ->
                        assertThat(params)
                                .containsEntry("id", "capture-preparation")
                                .containsEntry("field", "original-facts"));
            });
            assertThat(connectorBindings(config, PIPELINE))
                    .isNotNull()
                    .extracting(bindings -> bindings.get("handoff"))
                    .isNull();

            var cache = mongo.getDatabase(storage.cacheDatabase());
            assertThat(SystemCollections.SRS_CHAINS.on(cache).countDocuments()).isZero();
            assertThat(SystemCollections.SRS_CONSUMERS.on(cache).countDocuments()).isZero();

            control.stop(PIPELINE, true);
            Await.until("the clearing stop to settle to STOPPED/CLEARED", Duration.ofSeconds(20),
                    () -> {
                        var status = control.pipelineStatus(PIPELINE);
                        return "STOPPED".equals(status.get("state"))
                                && "STOPPED".equals(status.get("displayState"))
                                && "CLEARED".equals(status.get("stopState"))
                                && !status.containsKey("failure");
                    },
                    () -> control.pipelineStatus(PIPELINE).toString());
            assertCleared(control);
            assertThat(connectorHandoff(config, PIPELINE)).isNull();
            control.deleteArtifact(PIPELINE, control.contentHash(PIPELINE));
            assertThat(control.artifact(PIPELINE)).isEmpty();
        }
    }

    private static RejectedFirstStart rejectFirstStart(PreparedNativeStore storage, Path directory) throws Exception {
        var source = EndpointAddress.uri(Files.createDirectory(directory.resolve("source")).toString());
        var target = EndpointAddress.uri(Files.createDirectory(directory.resolve("target")).toString());
        new FileEndpoints().seed(source, TABLE, SeedRows.generated(1));
        byte[] jar = Files.readAllBytes(E2eConnectorJar.buildInto(directory, CONNECTOR));
        var plugins = Files.createDirectory(directory.resolve("plugins"));
        try (var authoring = InProcessServer.startPrepared(storage,
                List.of("--" + ServerHandle.PLUGINS_DIRECTORY_SETTING + "=" + plugins))) {
            var control = login(storage, authoring);
            control.registerConnector(CONNECTOR, jar);
            control.discoverSchema("clear_source", CONNECTOR, source.settings());
            control.apply(Map.of("clear_source.tap.yml", sourceDefinition("clear_source", CONNECTOR, source)
                            + "mode: snapshot\ntables: [orders]\n",
                    "clear_target.tap.yml", sourceDefinition("clear_target", CONNECTOR, target),
                    PIPELINE + ".tap.yml", """
                            version: tapstate/v1
                            kind: pipeline
                            id: first_clear
                            source: clear_source
                            settings: { read_mode: snapshot_only }
                            serve:
                              from: orders
                              sync:
                                - source: clear_target
                            """));
            assertThat(authoring.stopPublishingObservations()).isPositive();
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            try (var domain = openConfiguration(storage)) {
                var intents = domain.intents();
                assertThat(domain.preparations().read(PIPELINE).orElseThrow().phase())
                        .isEqualTo(PipelinePreparation.Phase.UNASSIGNED);
                var pending = intents.pendingStart(PIPELINE).orElseThrow();
                intents.failStart(pending, IoError.DOCUMENT_UNREADABLE, Map.of("id", PIPELINE, "field", "revision"));
                return new RejectedFirstStart(plugins, target, jar, pending.intent().scope());
            }
        }
    }

    private static MongoConfigurationDomain openConfiguration(PreparedNativeStore storage) {
        var settings = new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5));
        return MongoConfigurationDomain.open(settings, storage.clusterId());
    }

    private static void assertCleared(ControlPlane control) {
        assertThat(control.pipelineStatus(PIPELINE)).containsEntry("displayState", "STOPPED")
                .containsEntry("stopState", "CLEARED").doesNotContainKey("failure");
        var item = control.pipelineCatalogItems(0).stream().filter(row -> PIPELINE.equals(row.get("id")))
                .findFirst().orElseThrow();
        assertThat(item.get("status")).isInstanceOfSatisfying(Map.class, status ->
                assertThat(status).containsEntry("displayState", "STOPPED").containsEntry("stopState", "CLEARED"));
    }

    private static Document connectorBindings(MongoDatabase config, String pipelineId) {
        var generation = config.getCollection("operator_generations").find(new Document("_id", pipelineId)).first();
        assertThat(generation).isNotNull();
        return generation.get("connectorBindings", Document.class);
    }

    private static Object connectorHandoff(MongoDatabase config, String pipelineId) {
        var bindings = connectorBindings(config, pipelineId);
        return bindings == null ? null : bindings.get("handoff");
    }

    private static ControlPlane login(PreparedNativeStore storage, ServerHandle server) {
        var control = new ControlPlane(server.baseUrl());
        storage.loginAndAwaitBusiness(control);
        return control;
    }

    private static String sourceDefinition(String id, String connector, EndpointAddress address) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: %s
                config: { uri: "%s" }
                """.formatted(id, connector, address.text("uri"));
    }
}
