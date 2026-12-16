package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.ChangeStreamPreAndPostImagesOptions;
import com.mongodb.client.model.CreateCollectionOptions;
import com.sun.jdi.VirtualMachine;
import com.sun.jdi.event.BreakpointEvent;
import com.sun.jdi.event.EventSet;
import com.sun.jdi.request.EventRequest;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.RequiresDocker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;
import org.bson.BsonDocument;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@RequiresDocker
class MongoSharedSnapshotStartupIT {
    @TempDir Path seeds;
    private static final int ROWS = 10_000;
    private static final BenchmarkOperators MAP = new BenchmarkOperators(BsonDocument.parse("""
            {"spec":"specs/map-basic.json","workload_spec":{"scenario":{"graph":[{"id":"project"}]}}}
            """), ROWS, false);

    @Test
    void existingCapturesDoNotStarveANewSnapshotPin() throws Exception {
        RealConnectorGate.require("mongodb");
        Files.copy(ConnectorJars.pathFor("mongodb"), seeds.resolve("mongodb-connector.jar"));
        var options = List.of("-Xmx768m", "-XX:ActiveProcessorCount=2",
                "-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=127.0.0.1:0",
                "-Djava.io.tmpdir=" + System.getProperty("java.io.tmpdir"));
        try (var storage = PreparedNativeStore.create();
                var client = MongoClients.create(storage.cacheUri());
                var server = RealProcessServer.startPreparedInJvm(storage.configurationUri(), options,
                        port -> List.of("--tapstate.connectors.seed-dir=" + seeds))) {
            System.out.println("OP pid=" + server.pid() + " log=" + server.output());
            server.awaitReady();
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            var lanes = new ArrayList<Lane>();
            String prefix = "startup_" + UUID.randomUUID().toString().replace("-", "");
            for (int i = 1; i <= 4; i++) {
                var lane = new Lane("flow" + i, client.getDatabase(prefix + "_in" + i),
                        client.getDatabase(prefix + "_out" + i));
                lanes.add(lane);
                lane.prepare(control);
            }
            for (var lane : lanes) {
                System.out.println("START " + lane.id);
                if (lane.id.equals("flow3")) overlapMaintenance(server, control, lane.id);
                else control.lifecycle(lane.id, LifecycleVerb.START);
                var outcome = Await.answered(lane.id + " to finish initial load", () ->
                        control.state(lane.id).filter(PipelineState.FAILED::equals).map(PipelineState::name)
                                .or(() -> control.initialLoad(lane.id).map(load -> String.valueOf(load.get("phase")))
                                        .filter("STREAMING"::equals)));
                if (outcome.equals("FAILED")) {
                    var code = control.failureCode(lane.id).orElseThrow();
                    var log = Files.readString(server.output());
                    String failure = "Pipeline " + lane.id + " entered FAILED [TS0480001]: {detail=MongoOperationTimeoutException}";
                    int at = log.indexOf(failure);
                    if (lane.id.equals("flow3") && code.equals("TS0480001") && at >= 0) {
                        String stack = log.substring(at);
                        assertThat(stack).containsSubsequence("MongoClaimOperations.snapshotPin(",
                                "MongoSrsConsumerStore.pinTransaction(", "SrsSnapshotPreparation.prepare(");
                        throw new AssertionError("Third shared snapshot pin timed out before CDC [TS0480001]");
                    }
                    throw new AssertionError("Unexpected initial load failure " + lane.id + " " + code);
                }
                lane.verify(ROWS);
                System.out.println("STREAMING " + lane.id + " exact rows=" + ROWS);
            }
            for (var lane : lanes) lane.source.getCollection("records").insertOne(lane.row(ROWS));
            for (var lane : lanes) {
                lane.verify(ROWS + 1);
                assertThat(control.failure(lane.id)).isEmpty();
                System.out.println("CDC " + lane.id + " exact rows=" + (ROWS + 1));
            }
        }
    }

    // Release two real retention reads as startup enters the coordinator, before the pin budget begins.
    private static void overlapMaintenance(RealProcessServer server, ControlPlane control, String id) throws Exception {
        var vm = server.attachDebugger();
        try {
            var type = vm.classesByName("io.tapstate.app.ScopedPipelineCaptureCoordinator").getFirst();
            var requests = vm.eventRequestManager();
            var read = requests.createBreakpointRequest(type.methodsByName("readMaintenanceSample").getFirst().location());
            var start = requests.createBreakpointRequest(type.methodsByName("startOwned").getFirst().location());
            read.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
            start.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
            read.enable();
            var first = awaitBreakpoint(vm, read);
            var second = awaitBreakpoint(vm, read);
            read.disable();
            start.enable();
            control.lifecycle(id, LifecycleVerb.START);
            var opening = awaitBreakpoint(vm, start);
            first.resume();
            second.resume();
            opening.resume();
            System.out.println("Released both maintenance workers and startup before pin submission");
        } finally {
            vm.dispose();
        }
    }

    private static EventSet awaitBreakpoint(VirtualMachine vm, EventRequest request) throws Exception {
        while (true) {
            var events = vm.eventQueue().remove(10000);
            if (events == null) throw new IllegalStateException("Missing overlap at " + request);
            for (var event : events) {
                if (event instanceof BreakpointEvent hit && event.request().equals(request)) {
                    System.out.println(hit.location() + " " + hit.thread().name());
                    return events;
                }
            }
            events.resume();
        }
    }

    private record Lane(String id, MongoDatabase source, MongoDatabase target) {
        Document row(int key) {
            return new Document("_id", (long) key).append("value", (long) key)
                    .append("label", id + "-" + key).append("payload", id);
        }

        void prepare(ControlPlane control) throws Exception {
            source.createCollection("records", new CreateCollectionOptions()
                    .changeStreamPreAndPostImagesOptions(new ChangeStreamPreAndPostImagesOptions(true)));
            source.getCollection("records").insertMany(IntStream.range(0, ROWS).mapToObj(this::row).toList());
            var json = new ObjectMapper();
            var src = Map.<String, Object>of("uri", SharedMongo.replicaSetUrl(source.getName()), "preImage", true);
            var dst = Map.of("uri", SharedMongo.replicaSetUrl(target.getName()));
            var resources = new java.util.LinkedHashMap<String, String>();
            resources.put(id + "-in.tap.yml", json.writeValueAsString(Map.of("version", "tapstate/v1", "kind", "source",
                    "id", id + "_in", "connector", "mongodb", "mode", "cdc", "tables", List.of("records"), "config", src)));
            resources.put(id + "-out.tap.yml", json.writeValueAsString(Map.of("version", "tapstate/v1", "kind", "source",
                    "id", id + "_out", "connector", "mongodb", "config", dst)));
            control.apply(resources);
            control.discoverSchema(id + "_in", "mongodb", src);
            resources.put(id + ".tap.yml", json.writeValueAsString(MAP.pipeline(id, false, source))
                    .replace("src_perf", id + "_in").replace("tgt_perf", id + "_out"));
            control.apply(resources);
        }

        void verify(int rows) {
            var records = target.getCollection("records");
            Await.until(id + " target rows", () -> records.countDocuments() == rows, () -> "" + records.countDocuments());
            assertThat(BenchmarkOperatorOracle.difference(MAP, source, target)).as(id).isNull();
        }
    }
}
