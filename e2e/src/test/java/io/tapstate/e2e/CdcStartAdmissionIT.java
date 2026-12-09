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
                var cases = List.of("NONE", "PARTIAL", "UNKNOWN");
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
                            Map.of("before", before, "recordingKey", recording, "sink", false));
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
                    assertThat(System.getProperty(recording + ".probe")).isEqualTo(before);
                    var answer = control.start(flow, List.of(), null);
                    assertThat(answer.status()).isEqualTo(409);
                    assertCdcBlock(answer.findings(), "source_" + suffix);
                    assertNoDesired(storage, flow);
                }
                var unknown = control.startChecks("flow_unknown");
                var unknownCdc = findings(unknown).stream().filter(row -> CdcStartCheck.ID.equals(row.get("check"))).toList();
                assertThat(unknownCdc).isNotEmpty().allSatisfy(row -> {
                    assertThat(row.get("behavior")).isEqualTo("WARN");
                    assertThat(row.get("code")).isEqualTo(StartCheckCode.CDC_BEFORE_IMAGE_UNVERIFIED.code());
                });
                assertThat(findings(unknown)).noneMatch(row -> "BLOCK".equals(row.get("behavior")));
                assertNoDesired(storage, "flow_unknown");
                assertThat(System.getProperty(recording + ".reader")).isNull();
                assertNoTargetWrites(storage);
                assertThat(server.stopPublishingObservationsAndAwaitWorkers()).isOne();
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
                        Map.of("before", "FULL", "recordingKey", recording, "sink", false));
                control.apply(Map.of("flow.tap.yml", pipeline("flow_deferred", "source_full"),
                        "source.tap.yml", endpoint("source_full", "FULL", recording, false),
                        "target.tap.yml", target(storage)));
                awaitTargetCheck(control, "flow_deferred");
                assertThat(server.stopPublishingObservationsAndAwaitWorkers()).isOne();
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
                control.discoverSchema("source_full", CONNECTOR, Map.of("before", "FULL", "recordingKey", recording, "sink", false));
                control.apply(Map.of("flow.tap.yml", pipeline(flow, "source_full"), "source.tap.yml", source,
                        "target.tap.yml", target(storage)));
                System.setProperty(recording + ".allowReader", "true");
                awaitTargetCheck(control, flow);
                var first = control.start(flow, List.of(), null);
                assertThat(first.status()).as("first START: %s", first.body()).isEqualTo(200);
                String position = Await.answered("the first direct reader to publish a durable anchor", Duration.ofSeconds(30),
                        () -> control.durablePosition(flow, TABLE));
                assertThat(server.stopPublishingObservationsAndAwaitWorkers()).isOne();
                var checkpoint = checkpoint(storage, flow);
                assertThat(checkpoint).isNotNull();

                control.lifecycle(flow, io.tapstate.core.lifecycle.LifecycleVerb.STOP);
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

    private static String endpoint(String id, String before, String recording, boolean sink) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: %s
                config: { before: %s, recordingKey: "%s", sink: %s }
                """.formatted(id, CONNECTOR, before, recording, sink)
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
                    "before":{"type":"string"},"recordingKey":{"type":"string"},"sink":{"type":"boolean"}}}},
                    "dataTypes":{"string":{"to":"TapString"},"integer":{"to":"TapNumber"},"array":{"to":"TapArray"}}}
                    """).formatted(CONNECTOR).getBytes(StandardCharsets.UTF_8));
            output.closeEntry();
        }
        return result;
    }
}
