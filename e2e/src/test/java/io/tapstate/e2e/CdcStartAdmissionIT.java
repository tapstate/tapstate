package io.tapstate.e2e;

import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.adapters.transform.TransformError;
import io.tapstate.control.core.CdcStartCheck;
import io.tapstate.control.core.StartCheckCode;
import io.tapstate.control.core.UnwindTargetIdentityCheck;
import io.tapstate.e2e.cdcfixture.CdcCapabilityConnector;
import io.tapstate.spi.store.IoError;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real HTTP admission on an explicitly upgraded native installation and a controlled PDK artifact. */
@RequiresDocker
class CdcStartAdmissionIT {
    private static final String CONNECTOR = "e2e_cdc_capability";
    private static final String TABLE = "orders";

    @BeforeAll
    static void requireTargetConnector() { RealConnectorGate.require("mongodb"); }

    @Test
    void aDraftConflictCanBeSavedAndAnAcceptedPublicationSurvivesStartRefusal(@TempDir Path directory)
            throws Exception {
        String flow = "draft_unwind";
        String recording = "tapstate.test.cdc-draft." + UUID.randomUUID();
        try (var storage = PreparedNativeStore.create()) {
            MongoConfigurationDomain.enableStartAdmission(new MongoConnectionSettings(storage.configurationUri(), null,
                    Duration.ofSeconds(5)), storage.clusterId());
            try (var server = InProcessServer.startPrepared(storage,
                    List.of("--" + ServerHandle.ALSO_ACCEPT_IDS_SETTING + "=" + CONNECTOR));
                    var mongo = MongoClients.create(storage.masterUri())) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector(CONNECTOR, Files.readAllBytes(connectorJar(directory)));
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                control.apply(Map.of("source.tap.yml", endpoint("draft_source", "NONE", recording, false)
                        + "srs: { enabled: false }\n", "target.tap.yml", target(storage)));
                control.discoverSchema("draft_source", CONNECTOR, sourceConfig("NONE", recording));

                String draftPath = "/api/pipelines/" + flow + "/draft";
                var append = unwindDraft(flow, "append");
                var upsert = unwindDraft(flow, "upsert");
                assertThat(control.createPipelineDraft(flow, append)).containsEntry("revision", 1L)
                        .containsEntry("publishedDraftRevision", null);

                var refusedPublication = checkDraftAndRejectPublication(control, flow, draftPath, upsert);

                var typed = Map.of("id", flow, "sources", List.of("draft_source"),
                        "settings", Map.of("readMode", "cdc_only"),
                        "transforms", List.of(Map.of("id", "expanded", "type", "unwind", "from", List.of(TABLE),
                                "path", "items", "includeArrayIndex", "ordinal", "elementType", "string")),
                        "serve", Map.of("from", "expanded", "sync", List.of(
                                Map.of("id", "sink", "source", "target", "writeMode", "append"))));
                assertSameConflict(control.sourceRequest("POST", "/api/pipelines", typed, null, 400).body(),
                        refusedPublication);
                control.sourceRequest("GET", "/api/pipelines/" + flow, null, null, 404);

                control.sourceRequest("PUT", draftPath, upsert, "\"1\"", 200);
                control.sourceRequest("POST", draftPath + ":preview",
                        Map.of("revision", 1, "configurationCheck", true, "candidate", upsert), null, 412);
                var published = Document.parse(control.sourceRequest("POST", draftPath + ":publish",
                        Map.of("revision", 2), null, 200).body());
                String hash = published.getString("artifactHash");
                assertThat(published).containsEntry("revision", 2).containsEntry("published", true);
                assertThat(System.getProperty(recording + ".probe")).isNull();

                var rows = mongo.getDatabase(storage.masterDatabase()).getCollection(TABLE);
                rows.insertOne(new Document("_id", "keep"));
                var started = control.start(flow, List.of(), hash);
                assertThat(started.status()).as("start response: %s", started.body()).isEqualTo(409);
                assertCdcBlock(started.findings(), "draft_source");
                assertThat(rows.find().into(new ArrayList<>())).containsExactly(new Document("_id", "keep"));
                assertNoDesired(storage, flow);
                assertThat(System.getProperty(recording + ".reader")).isNull();
                assertThat(control.pipelineDraft(flow).orElseThrow()).containsEntry("publishedDraftRevision", 2L)
                        .containsEntry("publishedArtifactHash", hash);

                assertSameConflict(control.sourceRequest("PUT", "/api/pipelines/" + flow, typed,
                        "\"" + hash + "\"", 400).body(), refusedPublication);
                var workspace = Files.createDirectory(directory.resolve("apply"));
                var yaml = pipeline(flow, "draft_source").replace("source: target, write_mode: upsert",
                        "id: sink, source: target, write_mode: append");
                var batch = Map.of("flow.tap.yml", yaml, "target.tap.yml", target(storage),
                        "source.tap.yml", endpoint("draft_source", "NONE", recording, false) + "srs: { enabled: false }\n");
                var refusedApply = control.applyExpectingRefusal(batch);
                assertThat(refusedApply.code()).isEqualTo(refusedPublication.getString("code"));
                assertThat(refusedApply.params()).isEqualTo(refusedPublication.get("params"));
                for (var entry : batch.entrySet()) Files.writeString(workspace.resolve(entry.getKey()), entry.getValue());
                var cli = CliOnce.runWithPassword(storage.password(),
                        List.of("-Duser.home=" + Files.createDirectory(directory.resolve("home"))),
                        "-c", server.baseUrl().toString(), "-u", storage.username(), "apply", workspace.toString());
                assertThat(cli.exitCode()).isEqualTo(1);
                assertThat(cli.stdout() + cli.stderr()).contains(refusedApply.code(), "expanded", "sink", "upsert")
                        .doesNotContain(probeSecret(recording));

                var publishedDraft = control.pipelineDraft(flow).orElseThrow();
                long currentRevision = ((Number) publishedDraft.get("revision")).longValue();
                control.sourceRequest("PUT", draftPath, append, "\"" + currentRevision + "\"", 200);
                control.sourceRequest("POST", draftPath + ":publish",
                        Map.of("revision", currentRevision + 1, "artifactHash", hash), null, 400);
                assertThat(control.pipelineDraft(flow).orElseThrow()).containsEntry("revision", currentRevision + 1)
                        .containsEntry("publishedDraftRevision", 2L).containsEntry("publishedArtifactHash", hash);
                assertThat(control.contentHash(flow)).isEqualTo(hash);
            } finally {
                System.clearProperty(recording + ".probe");
                System.clearProperty(recording + ".reader");
            }
        }
    }

    private static Document checkDraftAndRejectPublication(ControlPlane control, String flow, String draftPath,
            Map<String, Object> upsert) {
        var savedCheck = Document.parse(control.sourceRequest("POST", draftPath + ":preview",
                Map.of("revision", 1, "configurationCheck", true), null, 200).body());
        var findings = savedCheck.getList("findings", Document.class);
        assertThat(findings).singleElement().satisfies(finding -> {
            assertThat(finding).containsEntry("code", "TS0010025").containsEntry("behavior", "BLOCK");
            assertThat(finding.get("subject", Document.class)).containsEntry("nodeId", "unwind-node")
                    .containsEntry("step", "expanded").containsEntry("target", "sink");
            assertThat(finding.getString("solution")).contains("upsert");
        });
        assertThat(savedCheck.get("dependencyVersions", Document.class)).containsKeys("draft_source", "target");
        var candidateCheck = Document.parse(control.sourceRequest("POST", draftPath + ":preview",
                Map.of("revision", 1, "configurationCheck", true, "candidate", upsert), null, 200).body());
        assertThat(candidateCheck.getList("findings", Document.class)).isEmpty();
        assertThat(candidateCheck).containsKey("candidateFingerprint")
                .doesNotContainEntry("candidateFingerprint", savedCheck.get("candidateFingerprint"));
        assertThat(control.pipelineDraft(flow).orElseThrow()).containsEntry("revision", 1L)
                .containsEntry("publishedDraftRevision", null);
        var refusedPublication = Document.parse(control.sourceRequest("POST", draftPath + ":publish",
                Map.of("revision", 1), null, 400).body());
        assertThat(refusedPublication).containsEntry("code", findings.getFirst().getString("code"))
                .containsEntry("params", findings.getFirst().get("params"));
        return refusedPublication;
    }

    private static void assertSameConflict(String body, Document publication) {
        assertThat(Document.parse(body)).containsEntry("code", publication.getString("code"))
                .containsEntry("params", publication.get("params"));
    }

    private static Map<String, Object> unwindDraft(String id, String mode) {
        return Map.of("pipelineId", id, "mode", "dag", "name", id,
                "settings", Map.of("readMode", "cdc_only"),
                "graph", Map.of("nodes", List.of(
                        Map.of("id", "in", "type", "source", "sourceId", "draft_source", "table", TABLE),
                        Map.of("id", "unwind-node", "type", "unwind",
                                "config", Map.of("path", "items", "includeArrayIndex", "ordinal", "elementType", "string"),
                                "metadata", Map.of("stepId", "expanded")),
                        Map.of("id", "sink", "type", "target", "sourceId", "target", "table", TABLE,
                                "config", Map.of("writeMode", mode, "onFullLoad", "clear"))),
                        "edges", List.of(Map.of("id", "input", "source", "in", "target", "unwind-node"),
                                Map.of("id", "output", "source", "unwind-node", "target", "sink")),
                        "viewport", Map.of("x", 0, "y", 0, "zoom", 1)));
    }

    @Test
    void previewAndStartRejectInsufficientUnwindImagesWithoutPublishingDesiredState(@TempDir Path directory) throws Exception {
        String recording = "tapstate.test.cdc-admission." + UUID.randomUUID();
        try (var storage = PreparedNativeStore.create()) {
            MongoConfigurationDomain.enableStartAdmission(new MongoConnectionSettings(storage.configurationUri(), null,
                    Duration.ofSeconds(5)), storage.clusterId());
            try (var server = InProcessServer.startPrepared(storage,
                    List.of("--" + ServerHandle.ALSO_ACCEPT_IDS_SETTING + "=" + CONNECTOR))) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector(CONNECTOR, Files.readAllBytes(connectorJar(directory)));
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                var cases = List.of("NONE", "PARTIAL", "FULL", "UNKNOWN", "TIMEOUT");
                var slowConfig = new LinkedHashMap<String, Object>(sourceConfig("TIMEOUT", recording));
                slowConfig.put("table", "slow_orders");
                var resources = new LinkedHashMap<String, String>();
                resources.put("target.tap.yml", target(storage));
                for (String before : cases) {
                    String suffix = before.toLowerCase(java.util.Locale.ROOT);
                    resources.put("source_" + suffix + ".tap.yml", endpoint("source_" + suffix, before, recording, false));
                }
                resources.put("source_slow.tap.yml", fileSource("source_slow", slowConfig, true)
                        .replace("tables: [orders]", "tables: [slow_orders]"));
                control.apply(resources);
                control.discoverSchema("source_slow", CONNECTOR, slowConfig);
                for (String before : cases) {
                    String suffix = before.toLowerCase(java.util.Locale.ROOT);
                    control.discoverSchema("source_" + suffix, CONNECTOR,
                            sourceConfig(before, recording));
                }
                var pipelines = new LinkedHashMap<String, String>();
                for (String before : cases) {
                    String suffix = before.toLowerCase(java.util.Locale.ROOT);
                    pipelines.put("flow_" + suffix + ".tap.yml", pipeline("flow_" + suffix, "source_" + suffix));
                }
                resources.putAll(pipelines);
                var mixedPipeline = """
                        version: tapstate/v1
                        kind: pipeline
                        id: flow_mixed
                        source: [{ id: source_none, srs: false }, { id: source_slow, srs: false }]
                        settings: { read_mode: cdc_only }
                        transforms:
                          - id: expanded
                            from: [source_none.orders, source_slow.slow_orders]
                            type: filter
                            expr: "after.id == 'seed-order'"
                        serve:
                          from: expanded
                          sync: [{ source: target, write_mode: upsert }]
                        """;
                resources.put("flow_mixed.tap.yml", mixedPipeline);
                resources.put("flow_mixed_full.tap.yml", mixedPipeline.replace("flow_mixed", "flow_mixed_full")
                        .replace("source_none", "source_full"));
                resources.put("source_snapshot.tap.yml", endpoint("source_snapshot", "NONE", recording, false)
                        .replace("mode: cdc", "mode: snapshot"));
                resources.put("flow_snapshot.tap.yml", pipeline("flow_snapshot", "source_snapshot")
                        .replace("read_mode: cdc_only", "read_mode: snapshot_only"));
                resources.put("flow_unaffected.tap.yml", """
                        version: tapstate/v1
                        kind: pipeline
                        id: flow_unaffected
                        source: [{ id: source_none, srs: false }]
                        settings: { read_mode: cdc_only }
                        serve:
                          from: orders
                          sync: [{ source: target, write_mode: append }]
                        """);
                control.apply(resources);
                control.discoverSchema("source_snapshot", CONNECTOR, sourceConfig("NONE", recording));
                for (String before : List.of("NONE", "PARTIAL")) {
                    String suffix = before.toLowerCase(java.util.Locale.ROOT);
                    String flow = "flow_" + suffix;
                    var preview = control.startChecks(flow);
                    assertThat(preview.get("outcome")).isEqualTo("BLOCKED");
                    assertCdcBlock(findings(preview), "source_" + suffix);
                    assertThat(preview.toString()).doesNotContain(probeSecret(recording), "fixture-offset");
                    assertThat(System.getProperty(recording + ".probe")).isEqualTo(before);
                    var answer = control.start(flow, List.of(), null);
                    assertThat(answer.status()).isEqualTo(409);
                    assertCdcBlock(answer.findings(), "source_" + suffix);
                    assertNoDesired(storage, flow);
                }
                var cliHome = Files.createDirectory(directory.resolve("cli-home"));
                var jvm = List.of("-Duser.home=" + cliHome);
                String base = server.baseUrl().toString();
                var cliReport = CliOnce.runWithPassword(storage.password(), jvm,
                        "-c", base, "-u", storage.username(), "start", "flow_none", "--checks-only", "-o", "json");
                assertThat(cliReport.exitCode()).isEqualTo(1);
                assertThat(cliReport.stdout()).contains(StartCheckCode.CDC_BEFORE_IMAGE_REFUSED.code(), "flow_none");
                var forced = CliOnce.runWithPassword(storage.password(), jvm,
                        "-c", base, "-u", storage.username(), "start", "flow_none", "-y", "-o", "json");
                assertThat(forced.exitCode()).isEqualTo(1);
                assertThat(forced.stdout() + forced.stderr()).contains(StartCheckCode.CDC_BEFORE_IMAGE_REFUSED.code());
                assertNoDesired(storage, "flow_none");

                var unknown = control.startChecks("flow_unknown");
                var unknownCdc = findings(unknown).stream().filter(row -> CdcStartCheck.ID.equals(row.get("check"))).toList();
                assertThat(unknownCdc).isNotEmpty().allSatisfy(row -> {
                    assertThat(row.get("behavior")).isEqualTo("WARN");
                    assertThat(row.get("code")).isEqualTo(StartCheckCode.CDC_BEFORE_IMAGE_UNVERIFIED.code());
                });
                assertThat(findings(unknown)).noneMatch(row -> "BLOCK".equals(row.get("behavior")));
                assertNoDesired(storage, "flow_unknown");
                var timeout = control.startChecks("flow_timeout");
                assertThat(findings(timeout)).anySatisfy(row -> {
                    assertThat(row.get("check")).isEqualTo(CdcStartCheck.ID);
                    assertThat(row.get("behavior")).isEqualTo("WARN");
                    assertThat(((Map<?, ?>) row.get("params")).get("reason")).isEqualTo("deadline-exceeded");
                });
                assertThat(timeout.toString()).doesNotContain(probeSecret(recording), "fixture-offset");
                var mixed = control.start("flow_mixed", List.of(), null);
                assertThat(mixed.status()).as("START with a conflict and a slow source: %s", mixed.body()).isEqualTo(409);
                assertCdcBlock(mixed.findings(), "source_none");
                assertThat(mixed.findings()).anySatisfy(CdcStartAdmissionIT::assertSlowSourceWarning);
                assertNoDesired(storage, "flow_mixed");
                assertThat(System.getProperty(recording + ".reader")).isNull();
                assertNoTargetWrites(storage);
                assertThat(server.stopPublishingObservations()).isOne();
                var snapshot = startWithVerifiedUnwindTarget(storage, control, "flow_snapshot");
                assertThat(snapshot.status()).as("snapshot-only START: %s", snapshot.body()).isEqualTo(200);
                assertThat(snapshot.findings()).noneMatch(row -> CdcStartCheck.ID.equals(row.get("check")));
                var unaffected = control.start("flow_unaffected", List.of(), null);
                assertThat(unaffected.status()).as("unaffected append START: %s", unaffected.body()).isEqualTo(200);
                assertThat(unaffected.findings()).noneMatch(row -> CdcStartCheck.ID.equals(row.get("check")));
                var mixedAllowed = control.start("flow_mixed_full", List.of(), null);
                assertThat(mixedAllowed.status()).as("START with complete images and a slow source: %s", mixedAllowed.body())
                        .isEqualTo(200);
                var mixedWarnings = mixedAllowed.findings().stream()
                        .filter(row -> CdcStartCheck.ID.equals(row.get("check"))).toList();
                assertThat(mixedWarnings).isNotEmpty().allSatisfy(CdcStartAdmissionIT::assertSlowSourceWarning);
                var allowed = control.start("flow_unknown", List.of(), null);
                assertThat(allowed.status()).as("START with UNKNOWN: %s", allowed.body()).isEqualTo(200);
                assertThat(allowed.findings()).anySatisfy(row -> {
                    assertThat(row.get("check")).isEqualTo(CdcStartCheck.ID);
                    assertThat(row.get("behavior")).isEqualTo("WARN");
                });
                assertThat(control.logs("flow_unknown"))
                        .contains(StartCheckCode.CDC_BEFORE_IMAGE_UNVERIFIED.code(), "source_unknown", "orders", "expanded")
                        .doesNotContain(probeSecret(recording), "fixture-offset");
            }
        } finally {
            System.clearProperty(recording + ".probe");
            System.clearProperty(recording + ".reader");
            System.clearProperty(recording + ".writes");
        }
    }

    @Test
    void trackedNestRootBlocksOnNoneAndWarnsOnPartialWithoutBorrowingTheChildsFullEvidence(@TempDir Path directory)
            throws Exception {
        String recording = "tapstate.test.cdc-nest-admission." + UUID.randomUUID();
        String noneRecording = recording + ".none";
        String fullRecording = recording + ".full";
        var recordings = List.of(recording, noneRecording, fullRecording);
        var declarations = new java.util.concurrent.CountDownLatch(4);
        var published = java.util.concurrent.ConcurrentHashMap.<String>newKeySet();
        var interruptedReaders = java.util.concurrent.ConcurrentHashMap.<String>newKeySet();
        var readerWait = new java.util.concurrent.CountDownLatch(1);
        try (var storage = PreparedNativeStore.create()) {
            MongoConfigurationDomain.enableStartAdmission(new MongoConnectionSettings(storage.configurationUri(), null,
                    Duration.ofSeconds(5)), storage.clusterId());
            try (var server = InProcessServer.startPreparedBeforeSharedReader(storage,
                    List.of("--" + ServerHandle.ALSO_ACCEPT_IDS_SETTING + "=" + CONNECTOR), config -> {
                        if (!CONNECTOR.equals(config.connectorId())
                                || !(config.settings().get("recordingKey") instanceof String key)
                                || !recordings.contains(key)) return;
                        String reader = key + "/" + String.join(",", config.streams());
                        if (published.add(reader)) declarations.countDown();
                        // Let subscription close mark delivery closed before interrupting the parked worker.
                        try {
                            readerWait.await();
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            interruptedReaders.add(reader);
                            var stopping = new java.util.concurrent.CancellationException("fixture reader interrupted");
                            stopping.initCause(interrupted);
                            throw stopping;
                        }
                    })) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector(CONNECTOR, Files.readAllBytes(connectorJar(directory)));
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                var resources = new LinkedHashMap<String, String>();
                resources.put("target.tap.yml", target(storage));
                resources.put("root_none.tap.yml", nestEndpoint("root_none", "parents", "NONE", noneRecording));
                resources.put("root_partial.tap.yml", nestEndpoint("root_partial", "parents", "PARTIAL", recording));
                resources.put("root_full.tap.yml", nestEndpoint("root_full", "parents", "FULL", fullRecording));
                resources.put("child_full.tap.yml", nestEndpoint("child_full", "children", "FULL", recording));
                control.apply(resources);
                try (var retireLogs = (AutoCloseable) () ->
                        retireNestSourceLogs(control, noneRecording, recording, fullRecording, published, interruptedReaders)) {
                    control.discoverSchema("root_none", CONNECTOR, nestConfig("parents", "NONE", noneRecording));
                    control.discoverSchema("root_partial", CONNECTOR, nestConfig("parents", "PARTIAL", recording));
                    control.discoverSchema("root_full", CONNECTOR, nestConfig("parents", "FULL", fullRecording));
                    control.discoverSchema("child_full", CONNECTOR, nestConfig("children", "FULL", recording));
                    resources.put("nest_none.tap.yml", nestPipeline("nest_none", "root_none"));
                    resources.put("nest_partial.tap.yml", nestPipeline("nest_partial", "root_partial"));
                    resources.put("nest_full.tap.yml", nestPipeline("nest_full", "root_full"));
                    control.apply(resources);
                    assertThat(declarations.await(30, java.util.concurrent.TimeUnit.SECONDS))
                            .as("published CDC declarations: %s", published).isTrue();
                    assertThat(published).containsExactlyInAnyOrder(noneRecording + "/parents", recording + "/parents",
                            fullRecording + "/parents", recording + "/children");
                    var none = findings(control.startChecks("nest_none"));
                    assertThat(none).anySatisfy(row -> assertNestFinding(row, "root_none", "BLOCK",
                            StartCheckCode.CDC_BEFORE_IMAGE_REFUSED));
                    var refused = control.start("nest_none", List.of(), null);
                    assertThat(refused.status()).as("tracked Nest NONE START: %s", refused.body()).isEqualTo(409);
                    assertThat(refused.findings()).anySatisfy(row -> assertNestFinding(row, "root_none", "BLOCK",
                            StartCheckCode.CDC_BEFORE_IMAGE_REFUSED));
                    awaitTargetCheck(control, "nest_full");
                    var complete = control.startChecks("nest_full");
                    assertThat(complete.get("outcome")).isEqualTo("READY");
                    assertThat(findings(complete)).noneMatch(row -> CdcStartCheck.ID.equals(row.get("check"))
                            && ("BLOCK".equals(row.get("behavior"))
                                    || "root_full".equals(((Map<?, ?>) row.get("params")).get("source"))));
                    assertNoDesired(storage, "nest_none");
                    awaitTargetCheck(control, "nest_partial");
                    var partial = findings(control.startChecks("nest_partial"));
                    assertThat(partial).anySatisfy(row -> assertNestFinding(row, "root_partial", "WARN",
                            StartCheckCode.CDC_BEFORE_IMAGE_UNVERIFIED));
                    assertThat(partial).noneMatch(row -> CdcStartCheck.ID.equals(row.get("check"))
                            && "BLOCK".equals(row.get("behavior")));
                    assertNoDesired(storage, "nest_partial");
                    assertThat(System.getProperty(recording + ".probe.parents")).isEqualTo("PARTIAL");
                    assertThat(System.getProperty(recording + ".reader")).isNull();
                    try (var target = MongoClients.create(storage.masterUri())) {
                        assertThat(target.getDatabase(storage.masterDatabase()).listCollectionNames().into(new ArrayList<>())).isEmpty();
                    }
                }
            }
            assertThat(recordings).allSatisfy(key -> assertThat(System.getProperty(key + ".reader")).isNull());
            try (var target = MongoClients.create(storage.masterUri())) {
                assertThat(target.getDatabase(storage.masterDatabase()).listCollectionNames().into(new ArrayList<>())).isEmpty();
            }
        } finally {
            for (String key : recordings) {
                for (String suffix : List.of(".probe", ".probe.parents", ".probe.children", ".reader", ".writes")) {
                    System.clearProperty(key + suffix);
                }
            }
        }
    }

    private static void retireNestSourceLogs(ControlPlane control, String noneRecording, String recording,
            String fullRecording, java.util.Set<String> published, java.util.Set<String> interruptedReaders) {
        // Let the normal Source retirement interrupt the parked callbacks before the host drains them.
        org.junit.jupiter.api.Assertions.assertAll("disable the fixture Source logs",
                () -> disableNestSourceLog(control, "root_none", "parents", "NONE", noneRecording),
                () -> disableNestSourceLog(control, "root_partial", "parents", "PARTIAL", recording),
                () -> disableNestSourceLog(control, "root_full", "parents", "FULL", fullRecording),
                () -> disableNestSourceLog(control, "child_full", "children", "FULL", recording));
        var sourceIds = List.of("root_none", "root_partial", "root_full", "child_full");
        Await.until("the shared CDC subscriptions to close before host shutdown", Duration.ofSeconds(10),
                () -> interruptedReaders.equals(published) && sourceIds.stream().allMatch(source ->
                        "STOPPED".equals(control.srsDetails(source, "").get("logState"))),
                () -> "interrupted readers: " + interruptedReaders + ", Source logs: "
                        + sourceIds.stream().map(source -> control.srsDetails(source, "").get("logState")).toList());
    }

    private static void disableNestSourceLog(ControlPlane control, String source, String table, String before,
            String recording) {
        String path = "/api/sources/" + source;
        var current = control.sourceRequest("GET", path, null, null, 200);
        control.sourceRequest("PUT", path, Map.of("id", source, "connector", CONNECTOR, "mode", "cdc",
                "config", nestConfig(table, before, recording),
                "tables", List.of(Map.of("type", "literal", "name", table)), "srs", Map.of("enabled", false)),
                current.headers().firstValue("ETag").orElseThrow(), 200);
    }

    @Test
    void aRefusalAfterAcceptanceStopsDeferredFirstPreparationAndSurvivesRestart(@TempDir Path directory) throws Exception {
        String recording = "tapstate.test.cdc-admission." + UUID.randomUUID();
        var args = List.of("--" + ServerHandle.ALSO_ACCEPT_IDS_SETTING + "=" + CONNECTOR);
        try (var storage = PreparedNativeStore.create().retainingConnectorDirectory()) {
            MongoConfigurationDomain.enableStartAdmission(new MongoConnectionSettings(storage.configurationUri(), null,
                    Duration.ofSeconds(5)), storage.clusterId());
            try (var server = InProcessServer.startPrepared(storage, args)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector(CONNECTOR, Files.readAllBytes(connectorJar(directory)));
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                control.apply(Map.of("source.tap.yml", endpoint("source_full", "FULL", recording, false),
                        "target.tap.yml", target(storage)));
                control.discoverSchema("source_full", CONNECTOR,
                        sourceConfig("FULL", recording));
                control.apply(Map.of("flow.tap.yml", pipeline("flow_deferred", "source_full"),
                        "source.tap.yml", endpoint("source_full", "FULL", recording, false),
                        "target.tap.yml", target(storage)));
                awaitTargetCheck(control, "flow_deferred");
                assertThat(server.stopPublishingObservations()).isOne();
                var accepted = control.start("flow_deferred", List.of(), null);
                assertThat(accepted.status()).as("START report: %s", accepted.body()).isEqualTo(200);
                assertThat(System.getProperty(recording + ".probe")).isEqualTo("FULL");
                System.setProperty(recording + ".override", "NONE");
                Await.until("the deferred START to retain its CDC refusal", Duration.ofSeconds(20), () -> {
                    server.publishObservationsOnce();
                    return control.failureCode("flow_deferred").filter(StartCheckCode.CDC_BEFORE_IMAGE_REFUSED.code()::equals).isPresent();
                }, () -> control.pipelineStatus("flow_deferred").toString());
                assertThat(System.getProperty(recording + ".reader")).isNull();
                assertNoTargetWrites(storage);
            }
            // The next boot would now see a compatible connector, but the refused intent is final.
            System.clearProperty(recording + ".override");
            try (var server = InProcessServer.startPrepared(storage, args)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                assertThat(control.failureCode("flow_deferred")).contains(StartCheckCode.CDC_BEFORE_IMAGE_REFUSED.code());
                assertThat(control.failure("flow_deferred").orElseThrow().params().toString())
                        .doesNotContain(probeSecret(recording), "fixture-offset");
                assertThat(System.getProperty(recording + ".reader")).isNull();
                assertNoTargetWrites(storage);
            }
        } finally {
            System.clearProperty(recording + ".override");
            System.clearProperty(recording + ".probe");
            System.clearProperty(recording + ".reader");
            System.clearProperty(recording + ".writes");
        }
    }

    @Test
    void aRefusedStampedStartKeepsThePredecessorAndItsConfirmedPosition(@TempDir Path directory) throws Exception {
        String recording = "tapstate.test.cdc-admission." + UUID.randomUUID();
        String flow = "flow_stamped";
        var args = List.of("--" + ServerHandle.ALSO_ACCEPT_IDS_SETTING + "=" + CONNECTOR);
        try (var storage = PreparedNativeStore.create().retainingConnectorDirectory()) {
            MongoConfigurationDomain.enableStartAdmission(new MongoConnectionSettings(storage.configurationUri(), null,
                    Duration.ofSeconds(5)), storage.clusterId());
            try (var server = InProcessServer.startPrepared(storage, args)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector(CONNECTOR, Files.readAllBytes(connectorJar(directory)));
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                var source = endpoint("source_full", "FULL", recording, false);
                control.apply(Map.of("source.tap.yml", source, "target.tap.yml", target(storage)));
                control.discoverSchema("source_full", CONNECTOR, sourceConfig("FULL", recording));
                control.apply(Map.of("flow.tap.yml", pipeline(flow, "source_full"), "source.tap.yml", source,
                        "target.tap.yml", target(storage)));
                System.setProperty(recording + ".allowReader", "true");
                awaitTargetCheck(control, flow);
                var first = control.start(flow, List.of(), null);
                assertThat(first.status()).as("first START: %s", first.body()).isEqualTo(200);
                String position = Await.answered("the first direct reader to publish a durable anchor", Duration.ofSeconds(30),
                        () -> control.durablePosition(flow, TABLE));
                Await.until("the predecessor to be running", Duration.ofSeconds(30),
                        () -> control.state(flow).filter(io.tapstate.core.lifecycle.PipelineState.RUNNING::equals).isPresent(),
                        () -> control.pipelineStatus(flow).toString());
                assertThat(server.stopPublishingObservations()).isOne();
                var checkpoint = checkpoint(storage, flow);
                assertThat(checkpoint).isNotNull();
                var originalExecution = executionGeneration(storage, flow);
                assertThat(originalExecution).isPositive();

                control.stop(flow, false);
                var replacement = control.start(flow, List.of(), null);
                assertThat(replacement.status()).as("stamped START: %s", replacement.body()).isEqualTo(200);
                assertThat(replacement.body()).containsKey("rebuiltAtStateEpoch");
                System.setProperty(recording + ".override", "NONE");
                Await.until("the stamped START to retain its refusal", Duration.ofSeconds(20), () -> {
                    server.publishObservationsOnce();
                    return control.failureCode(flow).filter(StartCheckCode.CDC_BEFORE_IMAGE_REFUSED.code()::equals).isPresent();
                }, () -> control.pipelineStatus(flow).toString());
                assertThat(System.getProperty(recording + ".teardown")).isNull();
                assertThat(checkpoint(storage, flow)).isEqualTo(checkpoint);
                assertThat(executionGeneration(storage, flow)).isEqualTo(originalExecution);
                assertThat(control.durablePosition(flow, TABLE)).contains(position);
                assertNoTargetWrites(storage);
            }
            System.clearProperty(recording + ".reader");
            System.clearProperty(recording + ".override");
            try (var server = InProcessServer.startPrepared(storage, args)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                assertThat(control.failureCode(flow)).contains(StartCheckCode.CDC_BEFORE_IMAGE_REFUSED.code());
                assertThat(System.getProperty(recording + ".reader")).isNull();
                assertNoTargetWrites(storage);
            }
        } finally {
            for (String key : List.of(".allowReader", ".override", ".probe", ".reader", ".writes", ".teardown")) {
                System.clearProperty(recording + key);
            }
        }
    }

    @Test
    void joiningARetainedCachePreparesEvidenceBeforeAnyCaptureStarts() throws Exception {
        try (var storage = PreparedNativeStore.create(); var client = MongoClients.create(storage.cacheUri())) {
            var database = client.getDatabase(storage.cacheDatabase());
            var table = SystemCollections.SRS_CDC_CAPABILITIES;
            assertThat(table.on(database).listIndexes()).anyMatch(index ->
                    table.indexes().getFirst().indexName().equals(index.getString("name")));
            table.on(database).drop();
            try (var server = InProcessServer.startPrepared(storage, List.of())) {
                storage.loginAndAwaitBusiness(new ControlPlane(server.baseUrl()));
                Await.until("the retained CACHE evidence index to be prepared", Duration.ofSeconds(40),
                        () -> database.listCollectionNames().into(new ArrayList<>()).contains(table.collectionName())
                                && table.on(database).listIndexes().into(new ArrayList<>()).stream().anyMatch(index ->
                                table.indexes().getFirst().indexName().equals(index.getString("name"))),
                        () -> database.listCollectionNames().into(new ArrayList<>()).toString());
                assertThat(table.on(database).countDocuments()).isZero();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"NONE", "PARTIAL", "FULL"})
    void aFreshEarliestReaderUsesTheServingSrsWritersOwnEvidence(String before, @TempDir Path directory) throws Exception {
        String recording = "tapstate.test.cdc-admission." + UUID.randomUUID();
        var args = List.of("--" + ServerHandle.ALSO_ACCEPT_IDS_SETTING + "=" + CONNECTOR);
        try (var storage = PreparedNativeStore.create()) {
            MongoConfigurationDomain.enableStartAdmission(new MongoConnectionSettings(storage.configurationUri(), null,
                    Duration.ofSeconds(5)), storage.clusterId());
            try (var server = InProcessServer.startPrepared(storage, args);
                    var target = MongoClients.create(storage.masterUri())) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector(CONNECTOR, Files.readAllBytes(connectorJar(directory)));
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                String root = "history_source";
                var source = endpoint(root, before, recording, false);
                var sink = target(storage);
                var childConfig = new LinkedHashMap<String, Object>(sourceConfig("FULL", recording + ".child"));
                childConfig.put("table", "children");
                var child = fileSource("child_full", childConfig, true).replace("tables: [orders]", "tables: [children]");
                control.apply(Map.of("source.tap.yml", source, "target.tap.yml", sink, "child.tap.yml", child));
                control.discoverSchema("child_full", CONNECTOR, childConfig);
                control.discoverSchema(root, CONNECTOR, sourceConfig(before, recording));
                var seed = """
                        version: tapstate/v1
                        kind: pipeline
                        id: seed
                        source: [{ id: %s, srs: true }]
                        settings: { read_mode: cdc_only }
                        serve:
                          from: orders
                          sync: [{ source: target, write_mode: upsert, rename: { prefix: seed_ } }]
                        """.formatted(root);
                var consumer = pipeline("flow_history", root)
                        .replace("srs: false", "srs: true")
                        .replace("read_mode: cdc_only", "read_mode: cdc_only, start_from: earliest");
                var nested = nestPipeline("nest_history", root)
                        .replace("srs: false", "srs: true")
                        .replace(root + ".parents", root + ".orders")
                        .replace("read_mode: cdc_only", "read_mode: cdc_only, start_from: earliest");
                control.apply(Map.of("source.tap.yml", source, "target.tap.yml", sink, "child.tap.yml", child,
                        "seed.tap.yml", seed, "history.tap.yml", consumer, "nest_history.tap.yml", nested));
                System.setProperty(recording + ".allowReader", "true");
                System.setProperty(recording + ".seedOne", "true");
                var started = control.start("seed", List.of(), null);
                assertThat(started.status()).as("seed START: %s", started.body()).isEqualTo(200);
                Await.until("the serving SRS writer's first row to reach its sink", Duration.ofSeconds(40),
                        () -> target.getDatabase(storage.masterDatabase()).getCollection("seed_orders").countDocuments() == 1,
                        () -> control.pipelineStatus("seed").toString());
                var preview = control.startChecks("flow_history");
                var unwind = findings(preview);
                var nest = findings(control.startChecks("nest_history"));
                if ("FULL".equals(before)) {
                    assertHistoryFinding(unwind, root, "expanded", "WARN");
                    assertThat(nest).noneMatch(row -> CdcStartCheck.ID.equals(row.get("check"))
                            && root.equals(((Map<?, ?>) row.get("params")).get("source")));
                    assertThat(server.stopPublishingObservations()).isOne();
                    var allowed = startWithVerifiedUnwindTarget(storage, control, "flow_history");
                    assertThat(allowed.status()).as("SRS FULL START: %s", allowed.body()).isEqualTo(200);
                    return;
                }
                assertHistoryFinding(unwind, root, "expanded", "BLOCK");
                var refused = control.start("flow_history", List.of(), null);
                assertThat(refused.status()).as("SRS START: %s", refused.body()).isEqualTo(409);
                assertCdcBlock(refused.findings(), root);
                assertNoDesired(storage, "flow_history");
                assertNoTargetWrites(storage);
                if ("PARTIAL".equals(before)) {
                    assertHistoryFinding(nest, root, "assembled", "WARN");
                    assertThat(nest).noneMatch(row -> CdcStartCheck.ID.equals(row.get("check")) && "BLOCK".equals(row.get("behavior")));
                    return;
                }
                assertHistoryFinding(nest, root, "assembled", "BLOCK");
                var refusedNest = control.start("nest_history", List.of(), null);
                assertThat(refusedNest.status()).as("Nest SRS START: %s", refusedNest.body()).isEqualTo(409);
                assertThat(refusedNest.findings()).anySatisfy(row -> assertNestFinding(row, root, "BLOCK",
                        StartCheckCode.CDC_BEFORE_IMAGE_REFUSED, TABLE));
                assertNoDesired(storage, "nest_history");
                try (var cache = MongoClients.create(storage.cacheUri())) {
                    var database = cache.getDatabase(storage.cacheDatabase());
                    var profile = profiledHistoryChecks(database, control, "flow_history", root);
                    var events = SystemCollections.SRS_EVENTS.on(database);
                    var event = events.find().first();
                    assertThat(event).isNotNull();
                    assertThat(event.toJson()).contains("seed-order");
                    var unrelated = java.util.stream.LongStream.range(0, 256)
                            .mapToObj(seq -> new Document(event).append("_id",
                                    new Document("ring", "cdc-unrelated-fixture").append("seq", seq)))
                            .toList();
                    events.insertMany(unrelated);
                    assertThat(profiledHistoryChecks(database, control, "flow_history", root)).isEqualTo(profile);
                    var evidence = SystemCollections.SRS_CDC_CAPABILITIES.on(database).find().into(new ArrayList<>());
                    assertThat(evidence).isNotEmpty();
                    assertThat(evidence.toString()).doesNotContain(probeSecret(recording), "fixture-offset", "seed-order");
                    assertThat(preview.toString() + refused.body() + refusedNest.body())
                            .doesNotContain(probeSecret(recording), "fixture-offset", "seed-order");
                }

                Await.answered("the original consumer to confirm its retained ring position", Duration.ofSeconds(20),
                        () -> control.durablePosition("seed", TABLE));
                control.stop("seed", false);
                Await.until("the original consumer to stop while retaining its position", Duration.ofSeconds(25),
                        () -> control.state("seed").filter(io.tapstate.core.lifecycle.PipelineState.STOPPED::equals).isPresent(),
                        () -> control.pipelineStatus("seed").toString());
                // Retain the actual covered INSERT and remove only the optional proof for future events.
                try (var cache = MongoClients.create(storage.cacheUri())) {
                    var evidence = SystemCollections.SRS_CDC_CAPABILITIES.on(cache.getDatabase(storage.cacheDatabase()));
                    assertThat(evidence.updateMany(new Document(), new Document("$set", new Document("enabled", false)))
                            .getMatchedCount()).isPositive();
                }
                String retained = consumer.replace("id: flow_history", "id: seed");
                control.apply(Map.of("source.tap.yml", source, "target.tap.yml", sink, "retained.tap.yml", retained));
                var afterConfirmed = findings(control.startChecks("seed"));
                assertThat(afterConfirmed).noneMatch(row -> CdcStartCheck.ID.equals(row.get("check"))
                        && "BLOCK".equals(row.get("behavior")));
                assertThat(afterConfirmed).anySatisfy(row -> {
                    assertThat(row.get("check")).isEqualTo(CdcStartCheck.ID);
                    assertThat(row.get("behavior")).isEqualTo("WARN");
                    var params = (Map<?, ?>) row.get("params");
                    assertThat(((Number) params.get("doneThrough")).longValue())
                            .isGreaterThanOrEqualTo(((Number) params.get("latestSequence")).longValue());
                });
                assertThat(target.getDatabase(storage.masterDatabase()).getCollection("seed_orders").countDocuments()).isEqualTo(1);
                assertNoTargetWrites(storage);
            }
        } finally {
            for (String key : List.of(".allowReader", ".seedOne", ".probe", ".reader", ".writes", ".teardown")) {
                System.clearProperty(recording + key);
            }
        }
    }

    @Test
    void selectedSrsEvidenceQueriesFollowTheRequestedTablesOfOneReader(@TempDir Path directory) throws Exception {
        String recording = "tapstate.test.cdc-admission." + UUID.randomUUID();
        String sourceId = "cost_source";
        var args = List.of("--" + ServerHandle.ALSO_ACCEPT_IDS_SETTING + "=" + CONNECTOR);
        try (var storage = PreparedNativeStore.create()) {
            MongoConfigurationDomain.enableStartAdmission(new MongoConnectionSettings(storage.configurationUri(), null,
                    Duration.ofSeconds(5)), storage.clusterId());
            try (var server = InProcessServer.startPrepared(storage, args);
                    var target = MongoClients.create(storage.masterUri());
                    var cache = MongoClients.create(storage.cacheUri())) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector(CONNECTOR, Files.readAllBytes(connectorJar(directory)));
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                var config = new LinkedHashMap<String, Object>(sourceConfig("NONE", recording));
                config.put("extraTable", "second_orders");
                String source = fileSource(sourceId, config, true).replace("tables: [orders]", "tables: [orders, second_orders]");
                var directConfig = new LinkedHashMap<String, Object>(sourceConfig("NONE", recording + ".direct"));
                directConfig.put("table", "direct_orders");
                String direct = fileSource("direct_source", directConfig, true).replace("tables: [orders]", "tables: [direct_orders]");
                var resources = new LinkedHashMap<>(Map.of("source.tap.yml", source, "target.tap.yml", target(storage),
                        "direct.tap.yml", direct));
                control.apply(resources);
                control.discoverSchema(sourceId, CONNECTOR, config);
                control.discoverSchema("direct_source", CONNECTOR, directConfig);
                resources.put("seed.tap.yml", """
                        version: tapstate/v1
                        kind: pipeline
                        id: seed_cost
                        source: [{ id: cost_source, srs: true }]
                        settings: { read_mode: cdc_only }
                        serve:
                          from: [orders, second_orders]
                          sync: [{ source: target, write_mode: upsert, rename: { prefix: seed_ } }]
                        """);
                var one = pipeline("flow_history", sourceId)
                        .replace("srs: false", "srs: true")
                        .replace("read_mode: cdc_only", "read_mode: cdc_only, start_from: earliest");
                resources.put("one.tap.yml", one);
                resources.put("both.tap.yml", one.replace("flow_history", "flow_both")
                        .replace("from: orders", "from: [orders, second_orders]"));
                resources.put("combined.tap.yml", one.replace("flow_history", "flow_combined")
                        .replace("{ id: cost_source, srs: true }", "{ id: cost_source, srs: true }, { id: direct_source, srs: false }")
                        .replace("from: orders", "from: [cost_source.orders, direct_source.direct_orders]"));
                control.apply(resources);
                System.setProperty(recording + ".allowReader", "true");
                System.setProperty(recording + ".seedOne", "true");
                var accepted = control.start("seed_cost", List.of(), null);
                assertThat(accepted.status()).as("two-table writer START: %s", accepted.body()).isEqualTo(200);
                var sink = target.getDatabase(storage.masterDatabase());
                Await.until("the same writer to commit rows for both tables", Duration.ofSeconds(45),
                        () -> sink.getCollection("seed_orders").countDocuments() == 1
                                && sink.getCollection("seed_second_orders").countDocuments() == 1,
                        () -> control.pipelineStatus("seed_cost").toString());
                var database = cache.getDatabase(storage.cacheDatabase());
                var single = profiledHistoryChecks(database, control, "flow_history", sourceId);
                var multiple = profiledHistoryChecks(database, control, "flow_both", sourceId);
                assertThat(multiple.getFirst()).isEqualTo(single.getFirst() * 2);
                assertThat(findings(control.startChecks("flow_both"))).anySatisfy(row -> {
                    assertThat(row.get("check")).isEqualTo(CdcStartCheck.ID);
                    assertThat(row.get("behavior")).isEqualTo("BLOCK");
                    assertThat(((Map<?, ?>) row.get("params")).get("table")).isEqualTo("second_orders");
                });
                assertNoDesired(storage, "flow_history");
                assertNoDesired(storage, "flow_both");
                var capabilities = SystemCollections.SRS_CDC_CAPABILITIES.on(database);
                var evidenceIndex = new Document("name", "srs_capability_range").append("hidden", true);
                database.runCommand(new Document("collMod", capabilities.getNamespace().getCollectionName())
                        .append("index", evidenceIndex));
                try {
                    assertThatThrownBy(() -> capabilities.find().hintString("srs_capability_range").first())
                            .isInstanceOf(MongoCommandException.class);
                    var unavailable = findings(control.startChecks("flow_history"));
                    assertHistoryFinding(unavailable, sourceId, "expanded", "WARN");
                    assertThat(unavailable).noneMatch(row -> CdcStartCheck.ID.equals(row.get("check"))
                            && "BLOCK".equals(row.get("behavior")));
                    var combined = control.start("flow_combined", List.of(), null);
                    assertThat(combined.status()).as("START with an independent direct conflict: %s", combined.body())
                            .isEqualTo(409);
                    assertHistoryFinding(combined.findings(), sourceId, "expanded", "WARN");
                    assertThat(combined.findings()).anySatisfy(row -> {
                        assertThat(row.get("check")).isEqualTo(CdcStartCheck.ID);
                        assertThat(row.get("behavior")).isEqualTo("BLOCK");
                        var params = (Map<?, ?>) row.get("params");
                        assertThat(params.get("source")).isEqualTo("direct_source");
                        assertThat(params.get("table")).isEqualTo("direct_orders");
                    });
                    assertNoDesired(storage, "flow_history");
                    assertNoDesired(storage, "flow_combined");
                    assertThat(sink.getCollection("seed_orders").countDocuments()).isOne();
                    control.stop("seed_cost", false);
                    Await.until("the writer to stop with its original replay state", Duration.ofSeconds(30),
                            () -> control.state("seed_cost").filter(io.tapstate.core.lifecycle.PipelineState.STOPPED::equals).isPresent(),
                            () -> control.pipelineStatus("seed_cost").toString());
                    resources.computeIfPresent("seed.tap.yml", (file, definition) ->
                            definition.replace("read_mode: cdc_only", "read_mode: snapshot_and_cdc"));
                    control.apply(resources);
                    var chains = SystemCollections.SRS_CHAINS.on(database);
                    var original = chains.find().first();
                    assertThat(original).isNotNull();
                    var chain = new Document("_id", original.get("_id"));
                    var originalConfirmation = storedConfirmation(database, true);
                    assertThat(originalConfirmation).isPresent();
                    assertThat(chains.deleteOne(chain).getDeletedCount()).isOne();
                    try {
                        var replacement = control.start("seed_cost", List.of(), null);
                        assertThat(replacement.status()).as("START with an unproven retained checkpoint: %s", replacement.body())
                                .isEqualTo(200);
                        assertThat(replacement.findings()).anySatisfy(row -> {
                            assertThat(row.get("check")).isEqualTo(CdcStartCheck.ID);
                            assertThat(row.get("behavior")).isEqualTo("WARN");
                            assertThat(((Map<?, ?>) row.get("params")).get("reasonCode"))
                                    .isEqualTo(IoError.SRS_CHECKPOINT_UNPROVEN.code());
                        });
                        Await.until("the existing capture recovery guard to require a rebuild", Duration.ofSeconds(30),
                                () -> control.failureCode("seed_cost").filter(IoError.CAPTURE_STATE_REBUILD_REQUIRED.code()::equals)
                                        .isPresent(),
                                () -> control.pipelineStatus("seed_cost").toString());
                        assertThat(storedConfirmation(database, true)).isEqualTo(originalConfirmation);
                        assertThat(sink.getCollection("seed_orders").countDocuments()).isOne();
                        assertThat(sink.getCollection("seed_second_orders").countDocuments()).isOne();
                    } finally {
                        chains.insertOne(original);
                    }
                } finally {
                    database.runCommand(new Document("collMod", capabilities.getNamespace().getCollectionName())
                            .append("index", evidenceIndex.append("hidden", false)));
                }
                assertCdcBlock(findings(control.startChecks("flow_history")), sourceId);
            }
        } finally {
            for (String key : List.of(".allowReader", ".seedOne", ".probe", ".reader", ".writes", ".teardown")) {
                System.clearProperty(recording + key);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void anAdmittedReaderDoesNotAcknowledgeAnIdentityOnlyUnwindUpdate(boolean shared, @TempDir Path directory) throws Exception {
        String recording = "tapstate.test.cdc-admission." + UUID.randomUUID();
        String flow = "flow_guard";
        var args = List.of("--" + ServerHandle.ALSO_ACCEPT_IDS_SETTING + "=" + CONNECTOR);
        try (var storage = PreparedNativeStore.create()) {
            MongoConfigurationDomain.enableStartAdmission(new MongoConnectionSettings(storage.configurationUri(), null,
                    Duration.ofSeconds(5)), storage.clusterId());
            try (var server = InProcessServer.startPrepared(storage, args);
                    var target = MongoClients.create(storage.masterUri());
                    var cache = MongoClients.create(storage.cacheUri())) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector(CONNECTOR, Files.readAllBytes(connectorJar(directory)));
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                var resources = new LinkedHashMap<String, String>();
                resources.put("source.tap.yml", endpoint("source_full", "FULL", recording, false));
                resources.put("target.tap.yml", target(storage));
                control.apply(resources);
                control.discoverSchema("source_full", CONNECTOR, sourceConfig("FULL", recording));
                String definition = pipeline(flow, "source_full");
                resources.put("pipeline.tap.yml", shared ? definition.replace("srs: false", "srs: true") : definition);
                control.apply(resources);
                awaitTargetCheck(control, flow);
                System.setProperty(recording + ".allowReader", "true");
                System.setProperty(recording + ".seedOne", "true");
                var admitted = startWithVerifiedUnwindTarget(storage, control, flow);
                assertThat(admitted.status()).as("admitted Unwind START: %s", admitted.body()).isEqualTo(200);
                var rows = target.getDatabase(storage.masterDatabase()).getCollection(TABLE);
                Await.until("the complete INSERT to reach the sink", Duration.ofSeconds(40),
                        () -> rows.countDocuments(new Document("items", "one")) == 1,
                        () -> control.pipelineStatus(flow).toString());
                Await.answered("the complete INSERT to be acknowledged", Duration.ofSeconds(20),
                        () -> control.durablePosition(flow, TABLE));
                var database = cache.getDatabase(storage.cacheDatabase());
                var initial = Await.answered("the safe INSERT to advance the stored acknowledgement", Duration.ofSeconds(30),
                        () -> storedConfirmation(database, shared));
                System.setProperty(recording + ".identityOnly", "true");
                Await.until("the existing Unwind image guard to refuse the UPDATE", Duration.ofSeconds(30),
                        () -> control.failureCode(flow).filter(TransformError.UNWIND_NEEDS_A_COMPLETE_BEFORE_IMAGE.code()::equals)
                                .isPresent(),
                        () -> control.pipelineStatus(flow).toString());
                assertThat(storedConfirmation(database, shared)).contains(initial);
                assertThat(rows.find(new Document("id", "seed-order")).into(new ArrayList<>()))
                        .singleElement().satisfies(row -> assertThat(row.get("items")).isEqualTo("one"));
                if (shared) {
                    assertThat(SystemCollections.SRS_EVENTS.on(database).countDocuments(new Document("op", "u")))
                            .isOne();
                }
            }
        } finally {
            for (String key : List.of(".allowReader", ".seedOne", ".identityOnly", ".probe", ".reader", ".writes", ".teardown")) {
                System.clearProperty(recording + key);
            }
        }
    }

    @Test
    void aSingleWriterReportsTheMissingOldMatchKeyAfterAdmittingCdc(@TempDir Path directory) throws Exception {
        String recording = "tapstate.test.cdc-admission." + UUID.randomUUID();
        String flow = "single_writer";
        var args = List.of("--" + ServerHandle.ALSO_ACCEPT_IDS_SETTING + "=" + CONNECTOR);
        try (var storage = PreparedNativeStore.create()) {
            MongoConfigurationDomain.enableStartAdmission(new MongoConnectionSettings(storage.configurationUri(), null,
                    Duration.ofSeconds(5)), storage.clusterId());
            try (var server = InProcessServer.startPrepared(storage, args);
                    var target = MongoClients.create(storage.masterUri());
                    var cache = MongoClients.create(storage.cacheUri())) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector(CONNECTOR, Files.readAllBytes(connectorJar(directory)));
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                var resources = new LinkedHashMap<String, String>();
                resources.put("source.tap.yml", endpoint("source_unknown", "UNKNOWN", recording, false));
                resources.put("target.tap.yml", target(storage));
                control.apply(resources);
                control.discoverSchema("source_unknown", CONNECTOR, sourceConfig("UNKNOWN", recording));
                var rows = target.getDatabase(storage.masterDatabase()).getCollection(TABLE);
                rows.createIndex(new Document("id", 1), new com.mongodb.client.model.IndexOptions().unique(true));
                resources.put("pipeline.tap.yml", """
                        version: tapstate/v1
                        kind: pipeline
                        id: single_writer
                        source: [{ id: source_unknown, srs: false }]
                        settings: { read_mode: cdc_only }
                        serve:
                          from: orders
                          sync:
                            - { id: output, source: target, write_mode: upsert, match_fields: [id], execution: { parallelism: 1 } }
                        """);
                control.apply(resources);
                System.setProperty(recording + ".allowReader", "true");
                System.setProperty(recording + ".seedOne", "true");
                var start = control.start(flow, List.of(), null);
                assertThat(start.status()).as("START report: %s", start.body()).isEqualTo(200);
                assertThat(start.findings()).anySatisfy(row -> assertThat(row)
                        .containsEntry("behavior", "WARN").containsEntry("code", StartCheckCode.CDC_BEFORE_IMAGE_UNVERIFIED.code()));
                var database = cache.getDatabase(storage.cacheDatabase());
                Await.until("safe INSERT to reach the target", Duration.ofSeconds(40),
                        () -> rows.countDocuments(new Document("id", "seed-order")) == 1, () -> control.logs(flow));
                var confirmed = Await.answered("the safe INSERT to be acknowledged", Duration.ofSeconds(30),
                        () -> storedConfirmation(database, false));
                System.setProperty(recording + ".missingOldKey", "true");
                var failure = Await.answered("the writer to report the missing previous key", Duration.ofSeconds(30),
                        () -> control.failure(flow));
                assertThat(failure.code()).isEqualTo(io.tapstate.runtime.engine.EngineError.ROUTING_KEY_MISSING.code());
                assertThat(failure.params()).containsEntry("node", "serve.output")
                        .containsEntry("stream", TABLE).containsEntry("columns", "id");
                var report = (Map<?, ?>) control.pipelineStatus(flow).get("failure");
                assertThat(report.get("solution")).asString().contains("key in both images, even with one writer");
                assertThat(storedConfirmation(database, false)).contains(confirmed);
                assertThat(rows.find(new Document("id", "seed-order")).first()).containsEntry("items", List.of("one"));
            }
        } finally {
            for (String suffix : List.of(".probe", ".reader", ".allowReader", ".seedOne", ".missingOldKey", ".teardown")) {
                System.clearProperty(recording + suffix);
            }
        }
    }

    private static Optional<List<Object>> storedConfirmation(MongoDatabase database, boolean shared) {
        var collection = shared ? SystemCollections.CACHE_SRS_CONSUMER_OFFSETS : SystemCollections.DIRECT_CHANNEL_OFFSETS;
        var cursors = collection.on(database).find().into(new ArrayList<>());
        assertThat(cursors).hasSize(1);
        var row = cursors.getFirst();
        var cursor = row.get(shared ? "progress" : "cursor", Document.class);
        if (!shared) {
            var acknowledged = cursor.get("sinkAcked", Document.class);
            return Optional.ofNullable(acknowledged).filter(value -> value.getLong("sequence") >= 0)
                    .map(value -> List.of(value));
        }
        var confirmed = cursor.getList("sinkAckedByTable", Document.class);
        var floor = row.getList("ringDoneThrough", Document.class);
        return confirmed.isEmpty() || floor.isEmpty() ? Optional.empty() : Optional.of(List.of(floor, confirmed));
    }

    @Test
    void crashAfterReaderRegistrationKeepsTheOriginalRecoveryEligibility(@TempDir Path directory) throws Exception {
        var mode = Files.writeString(directory.resolve("capability"), "FULL");
        var readers = directory.resolve("readers");
        var gate = directory.resolve("hold-target");
        var reached = directory.resolve("target-held");
        var jars = Files.readAllBytes(connectorJar(directory));
        String flow = "recover_after_reader";
        var config = new LinkedHashMap<String, Object>(sourceConfig("FULL", "fixture-recovery"));
        config.put("capabilityFile", mode.toString());
        config.put("readerFile", readers.toString());
        var targetConfig = Map.<String, Object>of("before", "UNKNOWN", "recordingKey", "fixture-recovery-target",
                "sink", true, "sinkGate", gate.toString(), "sinkGateReached", reached.toString());
        String source = fileSource("source_full", config, true);
        String target = fileSource("target", targetConfig, false);
        var pipeline = """
                version: tapstate/v1
                kind: pipeline
                id: recover_after_reader
                source: [{ id: source_full, srs: false }]
                settings: { read_mode: cdc_only }
                transforms:
                  - { id: guarded, from: orders, type: filter, expr: "after.id == 'seed-order'" }
                serve:
                  from: guarded
                  sync: [{ source: target, write_mode: upsert }]
                """;
        try (var mongo = NetworkedMongo.startWithTestCommands();
                var storage = PreparedNativeStore.createOn(mongo).retainingConnectorDirectory();
                var observer = MongoClients.create(storage.cacheUri())) {
            MongoConfigurationDomain.enableStartAdmission(new MongoConnectionSettings(storage.configurationUri(), null,
                    Duration.ofSeconds(5)), storage.clusterId());
            try (var server = recoveryServer(storage, "first")) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector(CONNECTOR, jars);
                control.apply(Map.of("source.tap.yml", source, "target.tap.yml", target));
                control.discoverSchema("source_full", CONNECTOR, config);
                control.discoverSchema("target", CONNECTOR, targetConfig);
                control.apply(Map.of("source.tap.yml", source, "target.tap.yml", target, "flow.tap.yml", pipeline));
                Files.createFile(gate);
                var admin = observer.getDatabase("admin");
                var cache = observer.getDatabase(storage.cacheDatabase());
                var observations = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(cache);
                // Connector init can remain blocked while the scheduler reports RUNNING.
                // Hold the observation write itself until this owned process has been killed.
                admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "alwaysOn")
                        .append("data", new Document("failCommands", List.of("update"))
                                .append("namespace", observations.getNamespace().getFullName())
                                .append("blockConnection", true).append("blockTimeMS", 30000).append("errorCode", 13)));
                try {
                    var accepted = control.start(flow, List.of(), null);
                    assertThat(accepted.status()).as("START: %s", accepted.body()).isEqualTo(200);
                    Await.until("registered source and blocked target preparation", Duration.ofSeconds(35),
                            () -> Files.exists(readers) && Files.exists(reached), () -> control.pipelineStatus(flow).toString());
                    assertThat(SystemCollections.DIRECT_CHANNEL_OFFSETS.on(cache)
                            .countDocuments(new Document("current.anchor", new Document("$ne", null)))).isOne();
                    assertThat(observations.countDocuments(new Document("pipelineId", flow).append("state", "RUNNING")))
                            .isZero();
                    assertThat(admissionPhase(storage, flow)).isEqualTo("EFFECTS_POSSIBLE");
                    server.kill();
                } finally {
                    admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                }
            }
            Files.delete(gate);
            Files.writeString(mode, "NONE");
            try (var restarted = recoveryServer(storage, "replacement")) {
                var control = new ControlPlane(restarted.baseUrl());
                storage.loginAndAwaitBusiness(control);
                Await.until("the original intent to reopen its direct reader along recovery", Duration.ofSeconds(50),
                        () -> openedReaders(readers) > 1,
                        () -> control.pipelineStatus(flow).toString());
                assertThat(admissionPhase(storage, flow)).isEqualTo("EFFECTS_POSSIBLE");
                assertThat(control.failureCode(flow).orElse("")).isNotEqualTo(StartCheckCode.CDC_BEFORE_IMAGE_REFUSED.code());
            }
        }
    }

    private static List<Long> profiledHistoryChecks(MongoDatabase database, ControlPlane control, String flow, String source) {
        String collection = SystemCollections.SRS_CDC_CAPABILITIES.collectionName();
        var selected = new Document("$or", List.of(new Document("command.find", collection),
                new Document("command.collection", collection).append("op", "getmore")));
        var profile = database.getCollection("system.profile");
        database.runCommand(new Document("profile", 1).append("filter", selected));
        long before;
        try {
            before = profile.countDocuments(selected);
            assertCdcBlock(findings(control.startChecks(flow)), source);
        } finally {
            database.runCommand(new Document("profile", 0).append("filter", "unset"));
        }
        var reads = profile.find(selected).sort(new Document("$natural", 1)).skip(Math.toIntExact(before))
                .into(new ArrayList<>());
        assertThat(reads).isNotEmpty();
        long find = reads.stream().filter(row -> row.get("command", Document.class).containsKey("find")).count();
        long cursorReads = reads.size() - find;
        long keys = reads.stream().mapToInt(row -> row.getInteger("keysExamined", 0)).sum();
        long documents = reads.stream().mapToInt(row -> row.getInteger("docsExamined", 0)).sum();
        long returned = reads.stream().mapToInt(row -> row.getInteger("nreturned", 0)).sum();
        assertThat(find).isPositive();
        assertThat(returned).isPositive();
        return List.of(find, cursorReads, keys, documents, returned);
    }

    private static int openedReaders(Path log) {
        if (!Files.isRegularFile(log)) return 0;
        try {
            return Files.readAllLines(log).size();
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
    }

    private static RealProcessServer recoveryServer(PreparedNativeStore storage, String member) {
        return RealProcessServer.startPrepared(storage.configurationUri(), "127.0.0.1", storage.connectorDirectory(),
                port -> List.of("--tapstate.cluster.id=" + storage.clusterId(),
                        "--tapstate.cluster.node-id=" + storage.clusterId() + "-" + member,
                        "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2",
                        "--" + ServerHandle.ALSO_ACCEPT_IDS_SETTING + "=" + CONNECTOR));
    }

    private static String fileSource(String id, Map<String, Object> config, boolean captures) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: %s
                config: %s
                """.formatted(id, CONNECTOR, io.tapstate.core.common.JsonWriter.write(config))
                + (captures ? "mode: cdc\ntables: [orders]\n" : "");
    }

    private static String admissionPhase(PreparedNativeStore storage, String pipeline) {
        try (var client = MongoClients.create(storage.configurationUri())) {
            var intent = SystemCollections.PIPELINE_INTENTS.on(client.getDatabase(storage.configurationDatabase()))
                    .find(new Document("_id", pipeline)).first();
            return java.util.Objects.requireNonNull(intent).get("startAdmission", Document.class).getString("phase");
        }
    }

    private static ControlPlane.StartAnswer startWithVerifiedUnwindTarget(
            PreparedNativeStore storage, ControlPlane control, String flow) {
        return Await.answered("the existing target verification to complete on START", Duration.ofSeconds(30), () -> {
            var result = control.start(flow, List.of(), null);
            var blocks = result.findings().stream().filter(row -> "BLOCK".equals(row.get("behavior"))).toList();
            if (result.status() == 409 && blocks.size() == 1
                    && UnwindTargetIdentityCheck.CHECK_ID.equals(blocks.getFirst().get("check"))
                    && "UNAVAILABLE".equals(blocks.getFirst().get("evaluation"))) {
                assertNoDesired(storage, flow);
                return Optional.empty();
            }
            return Optional.of(result);
        });
    }

    private static void awaitTargetCheck(ControlPlane control, String flow) {
        Await.until("the existing target identity check to complete", Duration.ofSeconds(30),
                () -> findings(control.startChecks(flow)).stream().noneMatch(row -> "BLOCK".equals(row.get("behavior"))),
                () -> control.startChecks(flow).toString());
    }

    private static Document checkpoint(PreparedNativeStore storage, String pipeline) {
        try (var client = MongoClients.create(storage.cacheUri())) {
            // Existing predecessor observation refreshes can touch its storage fence without moving the checkpoint.
            return SystemCollections.CACHE_PIPELINE_STATE.on(client.getDatabase(storage.cacheDatabase()))
                    .find(new Document("_id", pipeline))
                    .projection(new Document("epoch", 1).append("scope", 1).append("stateJson", 1).append("touchMillis", 1))
                    .first();
        }
    }

    private static long executionGeneration(PreparedNativeStore storage, String pipeline) {
        try (var client = MongoClients.create(storage.cacheUri())) {
            var claim = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(client.getDatabase(storage.cacheDatabase()))
                    .find(new Document("_id.resourceType", "PIPELINE_ACTUATION").append("_id.resourceId", pipeline))
                    .first();
            return java.util.Objects.requireNonNull(claim).getLong("executionGeneration");
        }
    }

    private static void assertNestFinding(Map<String, Object> row, String source, String behavior, StartCheckCode code) {
        assertNestFinding(row, source, behavior, code, "parents");
    }

    private static void assertNestFinding(Map<String, Object> row, String source, String behavior, StartCheckCode code,
            String table) {
        assertThat(row.get("check")).isEqualTo(CdcStartCheck.ID);
        assertThat(row.get("behavior")).isEqualTo(behavior);
        assertThat(row.get("code")).isEqualTo(code.code());
        var params = (Map<?, ?>) row.get("params");
        assertThat(params.get("source")).isEqualTo(source);
        assertThat(params.get("table")).isEqualTo(table);
        assertThat(params.get("operation")).isEqualTo("UPDATE");
        assertThat(params.get("step")).isEqualTo("assembled");
    }

    private static Map<String, Object> nestConfig(String table, String before, String recording) {
        var config = new LinkedHashMap<>(sourceConfig(before, recording));
        config.put("table", table);
        return Map.copyOf(config);
    }

    private static String nestEndpoint(String id, String table, String before, String recording) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: %s
                config: { before: %s, table: %s, recordingKey: "%s", sink: false, probeSecret: "%s" }
                mode: cdc
                tables: [%s]
                """.formatted(id, CONNECTOR, before, table, recording, probeSecret(recording), table);
    }

    private static String nestPipeline(String id, String rootSource) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: [{ id: %s, srs: true }, { id: child_full, srs: true }]
                settings: { read_mode: cdc_only }
                transforms:
                  - id: assembled
                    type: nest
                    from: { root: %s.parents, child: child_full.children }
                    root:
                      from: root
                      key: [id]
                      trackKeyChanges: true
                      embed:
                        - { from: child, on: { parent_id: id }, as: array, path: children, key: [child_id] }
                serve:
                  from: assembled
                  sync: [{ source: target, write_mode: upsert }]
                """.formatted(id, rootSource, rootSource);
    }

    private static void assertHistoryFinding(List<Map<String, Object>> report, String source, String step, String behavior) {
        assertThat(report).anySatisfy(row -> {
            assertThat(row.get("check")).isEqualTo(CdcStartCheck.ID);
            assertThat(row.get("behavior")).isEqualTo(behavior);
            var params = (Map<?, ?>) row.get("params");
            assertThat(params.get("source")).isEqualTo(source);
            assertThat(params.get("step")).isEqualTo(step);
            assertThat(params.get("operation")).isEqualTo("UPDATE");
            assertThat(params.get("first")).isNotNull();
        });
    }

    private static void assertSlowSourceWarning(Map<String, Object> row) {
        assertThat(row.get("check")).isEqualTo(CdcStartCheck.ID);
        assertThat(row.get("behavior")).isEqualTo("WARN");
        var params = (Map<?, ?>) row.get("params");
        assertThat(params.get("source")).isEqualTo("source_slow");
        assertThat(params.get("reason")).isEqualTo("deadline-exceeded");
    }

    private static void assertCdcBlock(List<Map<String, Object>> findings, String source) {
        assertThat(findings).anySatisfy(row -> {
            assertThat(row.get("check")).isEqualTo(CdcStartCheck.ID);
            assertThat(row.get("behavior")).isEqualTo("BLOCK");
            assertThat(row.get("code")).isEqualTo(StartCheckCode.CDC_BEFORE_IMAGE_REFUSED.code());
            var params = (Map<?, ?>) row.get("params");
            assertThat(params.get("source")).isEqualTo(source);
            assertThat(params.get("table")).isEqualTo(TABLE);
            assertThat(params.get("operation")).isEqualTo("UPDATE");
            assertThat(params.get("step")).isEqualTo("expanded");
        });
    }

    private static List<Map<String, Object>> findings(Map<String, Object> report) {
        var result = new ArrayList<Map<String, Object>>();
        for (var item : (List<?>) report.get("findings")) {
            var row = new LinkedHashMap<String, Object>();
            ((Map<?, ?>) item).forEach((key, value) -> row.put(String.valueOf(key), value));
            result.add(row);
        }
        return List.copyOf(result);
    }

    private static void assertNoDesired(PreparedNativeStore storage, String pipeline) {
        try (var client = MongoClients.create(storage.configurationUri())) {
            assertThat(SystemCollections.PIPELINE_INTENTS.on(client.getDatabase(storage.configurationDatabase()))
                    .find(new Document("_id", pipeline)).first()).isNull();
        }
    }

    private static void assertNoTargetWrites(PreparedNativeStore storage) {
        try (var client = MongoClients.create(storage.masterUri())) {
            assertThat(client.getDatabase(storage.masterDatabase()).getCollection(TABLE).countDocuments()).isZero();
        }
    }

    private static String target(PreparedNativeStore storage) {
        return """
                version: tapstate/v1
                kind: source
                id: target
                connector: mongodb
                config: { isUri: true, uri: "%s" }
                """.formatted(storage.masterUri());
    }

    private static String probeSecret(String recording) {
        return recording + ".private-config-marker";
    }

    private static Map<String, Object> sourceConfig(String before, String recording) {
        return Map.of("before", before, "recordingKey", recording, "sink", false, "probeSecret", probeSecret(recording));
    }

    private static String endpoint(String id, String before, String recording, boolean sink) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: %s
                config: { before: %s, recordingKey: "%s", sink: %s, probeSecret: "%s" }
                """.formatted(id, CONNECTOR, before, recording, sink, probeSecret(recording))
                + (sink ? "" : "mode: cdc\ntables: [orders]\n");
    }

    private static String pipeline(String id, String source) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: [{ id: %s, srs: false }]
                settings: { read_mode: cdc_only }
                transforms:
                  - id: expanded
                    from: orders
                    type: unwind
                    path: items
                    include_array_index: ordinal
                    element_type: string
                serve:
                  from: expanded
                  sync: [{ source: target, write_mode: upsert }]
                """.formatted(id, source);
    }

    private static Path connectorJar(Path directory) throws IOException {
        var manifest = new Manifest();
        manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
        manifest.getMainAttributes().put(Attributes.Name.IMPLEMENTATION_VERSION, "1.0");
        manifest.getMainAttributes().putValue("PDK-API-Version", "2.0.12");
        Path result = directory.resolve(CONNECTOR + ".jar");
        String entry = CdcCapabilityConnector.class.getName().replace('.', '/') + ".class";
        try (var output = new JarOutputStream(Files.newOutputStream(result), manifest);
             var compiled = CdcCapabilityConnector.class.getClassLoader().getResourceAsStream(entry)) {
            if (compiled == null) throw new IOException("compiled CDC connector fixture is absent");
            output.putNextEntry(new JarEntry(entry));
            compiled.transferTo(output);
            output.closeEntry();
            output.putNextEntry(new JarEntry("cdc-capability-spec.json"));
            output.write(("""
                    {"properties":{"id":"%s"},"configOptions":{"connection":{"type":"object","properties":{
                     "before":{"type":"string"},"recordingKey":{"type":"string"},"sink":{"type":"boolean"},"table":{"type":"string"},

                    "extraTable":{"type":"string"},"probeSecret":{"type":"string","x-component":"Password"},
                    "capabilityFile":{"type":"string"},"readerFile":{"type":"string"},
                    "sinkGate":{"type":"string"},"sinkGateReached":{"type":"string"}}}},
                    "dataTypes":{"string":{"to":"TapString"},"integer":{"to":"TapNumber"},"array":{"to":"TapArray"}}}
                    """).formatted(CONNECTOR).getBytes(StandardCharsets.UTF_8));
            output.closeEntry();
        }
        return result;
    }
}
