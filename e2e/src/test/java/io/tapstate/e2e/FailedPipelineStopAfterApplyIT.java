package io.tapstate.e2e;

import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.ContainerLabels;
import io.tapstate.testsupport.DockerGate;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;

import static org.assertj.core.api.Assertions.assertThat;

class FailedPipelineStopAfterApplyIT {

    private static final String CONNECTOR = "mongodb";
    private static final String PIPELINE = "failed_expression";
    private static final String PIPELINE_FILE = PIPELINE + ".tap.yml";
    private static final String SOURCE = "expression_source";
    private static final String TARGET = "expression_target";
    private static final String TABLE = "orders";

    @BeforeAll
    static void requireDockerAndConnector() {
        DockerGate.require();
        RealConnectorGate.require(CONNECTOR);
    }

    @Test
    void aFailedPipelineCanBeStoppedAfterPublishingTheCorrectedExpression() {
        try (var mongo = new MongoDBContainer("mongo:7.0"); var rows = new MongoEndpoints()) {
            mongo.withTmpFs(Map.of("/data/db", "rw", "/data/configdb", "rw"));
            ContainerLabels.configure(mongo);
            mongo.start();
            String sourceUri = mongo.getReplicaSetUrl(SOURCE);
            String targetUri = mongo.getReplicaSetUrl(TARGET);
            var target = EndpointAddress.uri(targetUri);
            rows.seed(EndpointAddress.uri(sourceUri), TABLE, SeedRows.generated(1));

            try (PreparedNativeStore storage = PreparedNativeStore.createOn(mongo);
                    InProcessServer server = InProcessServer.startPrepared(storage)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector(CONNECTOR, ConnectorJars.bytesFor(CONNECTOR));
                control.discoverSchema(SOURCE, CONNECTOR, Map.of("uri", sourceUri));
                var workspace = new LinkedHashMap<>(Map.of(
                        SOURCE + ".tap.yml", source(SOURCE, sourceUri, "mode: cdc\ntables: [orders]"),
                        TARGET + ".tap.yml", source(TARGET, targetUri, ""),
                        PIPELINE_FILE, pipeline("after.seq / (after.seq - after.seq)")));
                control.apply(workspace);
                String originalHash = control.contentHash(PIPELINE);
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                Await.until("the expression to fail at runtime", Duration.ofSeconds(45),
                        () -> control.state(PIPELINE).filter(PipelineState.FAILED::equals).isPresent()
                                && control.failureCode(PIPELINE).filter("TS0450001"::equals).isPresent(),
                        () -> control.pipelineStatus(PIPELINE).toString());
                assertThat(control.pipelineStatus(PIPELINE)).containsEntry("desiredState", "RUNNING");

                workspace.put(PIPELINE_FILE, pipeline("after.seq + 1"));
                control.apply(workspace);
                assertThat(control.contentHash(PIPELINE)).isNotEqualTo(originalHash);
                assertThat(control.pipelineStatus(PIPELINE)).containsEntry("desiredState", "RUNNING");

                control.stop(PIPELINE, true);
                Await.until("the failed pipeline to stop", Duration.ofSeconds(45),
                        () -> control.state(PIPELINE).filter(PipelineState.STOPPED::equals).isPresent(),
                        () -> control.pipelineStatus(PIPELINE).toString());
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                Await.until("the corrected expression to deliver a row under the original ID", Duration.ofSeconds(45),
                        () -> rows.fetch(target, TABLE, Map.of("id", 1L))
                                .filter(row -> row.get("seq") instanceof Number seq && seq.longValue() == 2L).isPresent(),
                        () -> control.pipelineStatus(PIPELINE).toString());
            }
        }
    }

    private static String source(String id, String uri, String settings) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: %s
                config: { uri: "%s" }
                %s
                """.formatted(id, CONNECTOR, uri, settings);
    }

    private static String pipeline(String expression) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: %s
                settings: { read_mode: snapshot_only }
                transforms:
                  - id: computed
                    from: [%s]
                    type: map
                    fields: { seq: "=%s" }
                serve:
                  from: computed
                  sync:
                    - source: %s
                """.formatted(PIPELINE, SOURCE, TABLE, expression, TARGET);
    }
}
