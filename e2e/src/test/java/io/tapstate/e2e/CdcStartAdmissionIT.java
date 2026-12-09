package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.control.core.CdcStartCheck;
import io.tapstate.control.core.StartCheckCode;
import io.tapstate.e2e.cdcfixture.CdcCapabilityConnector;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;

import static org.assertj.core.api.Assertions.assertThat;

/** Real HTTP admission on an explicitly upgraded native installation and a controlled PDK artifact. */
@RequiresDocker
class CdcStartAdmissionIT {
    private static final String CONNECTOR = "e2e_cdc_capability";
    private static final String TABLE = "orders";

    @BeforeAll
    static void requireTargetConnector() { RealConnectorGate.require("mongodb"); }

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
                var cases = List.of("NONE", "PARTIAL", "UNKNOWN", "TIMEOUT");
                var resources = new LinkedHashMap<String, String>();
                resources.put("target.tap.yml", target(storage));
                for (String before : cases) {
                    String suffix = before.toLowerCase(java.util.Locale.ROOT);
                    resources.put("source_" + suffix + ".tap.yml", endpoint("source_" + suffix, before, recording, false));
                }
                control.apply(resources);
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
                control.apply(resources);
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
                assertThat(System.getProperty(recording + ".reader")).isNull();
                assertNoTargetWrites(storage);
                assertThat(server.stopPublishingObservations()).isOne();
                var allowed = control.start("flow_unknown", List.of(), null);
                assertThat(allowed.status()).as("START with UNKNOWN: %s", allowed.body()).isEqualTo(200);
                assertThat(allowed.findings()).anySatisfy(row -> {
                    assertThat(row.get("check")).isEqualTo(CdcStartCheck.ID);
                    assertThat(row.get("behavior")).isEqualTo("WARN");
                });
            }
        } finally {
            System.clearProperty(recording + ".probe");
            System.clearProperty(recording + ".reader");
            System.clearProperty(recording + ".writes");
        }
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
        try (var storage = PreparedNativeStore.create()) {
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
                assertThat(control.durablePosition(flow, TABLE)).contains(position);
                assertNoTargetWrites(storage);
            }
        } finally {
            for (String key : List.of(".allowReader", ".override", ".probe", ".reader", ".writes", ".teardown")) {
                System.clearProperty(recording + key);
            }
        }
    }

    @Test
    void aFreshEarliestReaderRefusesIncompatibleHistoryFromTheServingSrsWriter(@TempDir Path directory) throws Exception {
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
                var source = endpoint("source_none", "NONE", recording, false);
                var sink = target(storage);
                control.apply(Map.of("source.tap.yml", source, "target.tap.yml", sink));
                control.discoverSchema("source_none", CONNECTOR,
                        sourceConfig("NONE", recording));
                var seed = """
                        version: tapstate/v1
                        kind: pipeline
                        id: seed
                        source: [{ id: source_none, srs: true }]
                        settings: { read_mode: cdc_only }
                        serve:
                          from: orders
                          sync: [{ source: target, write_mode: upsert, rename: { prefix: seed_ } }]
                        """;
                var consumer = pipeline("flow_history", "source_none")
                        .replace("srs: false", "srs: true")
                        .replace("read_mode: cdc_only", "read_mode: cdc_only, start_from: earliest");
                control.apply(Map.of("source.tap.yml", source, "target.tap.yml", sink,
                        "seed.tap.yml", seed, "history.tap.yml", consumer));
                System.setProperty(recording + ".allowReader", "true");
                System.setProperty(recording + ".seedOne", "true");
                var started = control.start("seed", List.of(), null);
                assertThat(started.status()).as("seed START: %s", started.body()).isEqualTo(200);
                Await.until("the serving SRS writer's first row to reach its sink", Duration.ofSeconds(40),
                        () -> target.getDatabase(storage.masterDatabase()).getCollection("seed_orders").countDocuments() == 1,
                        () -> control.pipelineStatus("seed").toString());
                var preview = control.startChecks("flow_history");
                assertCdcBlock(findings(preview), "source_none");
                assertThat(findings(preview)).anySatisfy(row -> {
                    assertThat(row.get("check")).isEqualTo(CdcStartCheck.ID);
                    assertThat(row.get("behavior")).isEqualTo("BLOCK");
                    assertThat(((Map<?, ?>) row.get("params")).get("first")).isNotNull();
                });
                var refused = control.start("flow_history", List.of(), null);
                assertThat(refused.status()).as("SRS START: %s", refused.body()).isEqualTo(409);
                assertCdcBlock(refused.findings(), "source_none");
                assertNoDesired(storage, "flow_history");
                assertNoTargetWrites(storage);
            }
        } finally {
            for (String key : List.of(".allowReader", ".seedOne", ".probe", ".reader", ".writes", ".teardown")) {
                System.clearProperty(recording + key);
            }
        }
    }

    private static void awaitTargetCheck(ControlPlane control, String flow) {
        Await.until("the existing target identity check to complete", Duration.ofSeconds(30),
                () -> findings(control.startChecks(flow)).stream().noneMatch(row -> "BLOCK".equals(row.get("behavior"))),
                () -> control.startChecks(flow).toString());
    }

    private static Document checkpoint(PreparedNativeStore storage, String pipeline) {
        try (var client = MongoClients.create(storage.cacheUri())) {
            return SystemCollections.CACHE_PIPELINE_STATE.on(client.getDatabase(storage.cacheDatabase()))
                    .find(new Document("_id", pipeline)).first();
        }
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
                     "before":{"type":"string"},"recordingKey":{"type":"string"},"sink":{"type":"boolean"},
                    "probeSecret":{"type":"string","x-component":"Password"}}}},
                    "dataTypes":{"string":{"to":"TapString"},"integer":{"to":"TapNumber"},"array":{"to":"TapArray"}}}
                    """).formatted(CONNECTOR).getBytes(StandardCharsets.UTF_8));
            output.closeEntry();
        }
        return result;
    }
}
