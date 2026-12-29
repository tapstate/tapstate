package io.tapstate.e2e;

import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClients;
import com.sun.jdi.LongValue;
import com.sun.jdi.ObjectReference;
import com.sun.jdi.StringReference;
import com.sun.jdi.Value;
import com.sun.jdi.VirtualMachine;
import com.sun.jdi.event.BreakpointEvent;
import com.sun.jdi.event.EventSet;
import com.sun.jdi.request.EventRequest;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.IoErrorDefinitions;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.StopReservation.StopPermit;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Drives the native Stop worker while the exact source tasklet is still closing. */
@RequiresDocker
class NativeStopCompletionIT {
    private static final String A = "stop_a";
    private static final String B = "stop_b";
    private static final String TABLE = "orders";
    private static final String PROCESSOR = "io.tapstate.runtime.srs.SrsSourceProcessor";
    private static final Duration READY = Duration.ofMinutes(2);

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aTakeoverKeepsStopPendingWhileTheOriginalMemberClosesItsCapture(boolean expireJetResult,
            @TempDir Path directory) throws Exception {
        try (var storage = PreparedNativeStore.create()) {
            String address = RoutableAddress.ofThisMachine();
            int firstPort = RealProcessServer.reservePort();
            int secondPort = RealProcessServer.reservePort();
            String seeds = address + ":" + firstPort + "," + address + ":" + secondPort;
            RealProcessServer.releasePort(firstPort);
            var memberJvm = ClusterMemberJvm.current();
            try (var first = startMember(storage, TwoMemberCluster.NODE_A, firstPort, seeds, address)) {
                try (var launch = RealProcessServer.preparePrepared(storage.configurationUri(), "0.0.0.0",
                            storage.connectorDirectory(), httpPort -> TwoMemberCluster.arguments(
                                    storage.clusterId(), TwoMemberCluster.NODE_B, secondPort, seeds, httpPort, address, null),
                            memberJvm, List.of("-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=127.0.0.1:0"));
                        var second = launch.launch();
                        var cache = MongoClients.create(storage.cacheUri())) {
                    second.awaitReady();
                    var next = new ControlPlane(second.baseUrl());
                    try {
                        storage.loginAndAwaitBusiness(next);
                    } catch (AssertionError startup) {
                        startup.addSuppressed(new AssertionError(memberJvm.startupDiagnostic(TwoMemberCluster.NODE_B, second.output())));
                        throw startup;
                    }
                    var running = startBeforeSuccessorScans(first, second, directory, storage);
                    String pipeline = running.pipelineId();
                    var control = running.control();
                    assertThat(control.pipelineControllerOf(pipeline)).contains(TwoMemberCluster.NODE_A);
                    first.awaitConvergenceIdle();
                    assertThat(first.hasLocalCapture(pipeline)).isTrue();
                    assertThat(first.advertisedControlUrl()).isEqualTo(first.baseUrl());
                    assertThat(first.stopPublishingObservationsAndAwaitWorkers()).isOne();
                    first.awaitObservationWorkersIdle();
                    Await.answered("the original controller's observation", () -> control.observedAt(pipeline));
                    var database = cache.getDatabase(storage.cacheDatabase());
                    var checkpoints = SystemCollections.CACHE_PIPELINE_STATE.on(database);
                    var observations = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(database);
                    var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database);
                    var key = new Document("_id", pipeline);
                    var driver = new Document("resourceId", pipeline).append("resourceType", "PIPELINE_ACTUATION");

                    first.withOriginalCaptureClosing(pipeline, expireJetResult, () -> next.stop(pipeline, false), () -> {
                        var checkpoint = Await.answered("the successor to reserve Stop", READY,
                                () -> java.util.Optional.ofNullable(checkpoints.find(
                                        new Document(key).append("stopReservation.completed", false)).first()));
                        assertThat(checkpoint).as("the reserved checkpoint stays running").containsEntry("stateJson", "RUNNING");
                        var reservation = checkpoint.get("stopReservation", Document.class);
                        var claim = claims.find(driver).first();
                        assertThat(claim).containsEntry("ownerNodeId", TwoMemberCluster.NODE_B);
                        // Wait for a fresh publication while the exact reservation is held and the original close is blocked.
                        var resultKey = new Document("_id.scope", checkpoint.get("scope"))
                                .append("_id.epoch", reservation.get("stopCompletionPermit", Document.class).getLong("checkpointEpoch"))
                                .append("_id.claimGeneration", claim.getLong("claimGeneration"))
                                .append("_id.executionGeneration", claim.getLong("executionGeneration"))
                                .append("_id.topologyRevision", claim.getLong("topologyRevision"))
                                .append("_id.node", TwoMemberCluster.NODE_B)
                                .append("_id.boot", claim.getString("ownerBootId"))
                                .append("state", "RUNNING")
                                .append("observedAt", new Document("$gt", java.util.Date.from(java.time.Instant.now())));
                        var result = Await.answered("the successor to publish while processing the reserved Stop", READY,
                                () -> java.util.Optional.ofNullable(observations.find(resultKey).first()));

                        assertThat(next.pipelineControllerOf(pipeline)).contains(TwoMemberCluster.NODE_B);
                        assertThat(checkpoints.find(key).first())
                                .as("the successor retains the running checkpoint and exact Stop reservation")
                                .containsEntry("stateJson", "RUNNING").containsEntry("stopReservation", reservation);
                        assertThat(result.get("metrics", Document.class))
                                .as("a pending close publishes no reconciliation failure")
                                .doesNotContainKey("reconcileFailuresInARow");
                        assertThat(next.explain(pipeline).get("pending")).isEqualTo(Map.of("reason", "STOP_PENDING"));
                    });

                    Await.until("the original reservation to retire after the close completes", READY, () -> {
                        var checkpoint = checkpoints.find(key).first();
                        return "STOPPED".equals(checkpoint.getString("stateJson")) && !checkpoint.containsKey("stopReservation");
                    }, () -> String.valueOf(checkpoints.find(key).first()));
                    assertThat(first.hasLocalCapture(pipeline)).isFalse();
                }
            } finally {
                RealProcessServer.releasePort(secondPort);
            }
        }
    }

    private static RunningPipeline startBeforeSuccessorScans(InProcessServer original, RealProcessServer successor,
            Path directory, PreparedNativeStore storage) throws Exception {
        var vm = successor.attachDebugger();
        try {
            var driver = vm.classesByName("io.tapstate.app.ConvergenceDriver").getFirst();
            var schedule = driver.methodsByName("schedule").getFirst();
            var request = vm.eventRequestManager().createBreakpointRequest(schedule.location());
            request.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
            request.enable();
            long deadline = System.nanoTime() + READY.toNanos();
            while (System.nanoTime() < deadline) {
                var events = vm.eventQueue().remove(1000);
                if (events == null) continue;
                try {
                    if (events.stream().anyMatch(event -> request.equals(event.request()))) {
                        request.disable();
                        return RunningPipeline.started(original, directory, storage);
                    }
                } finally {
                    events.resume();
                }
            }
            throw new AssertionError("the successor did not reach its scheduled convergence");
        } finally {
            vm.dispose();
        }
    }

    private static InProcessServer startMember(PreparedNativeStore storage, String node, int port, String seeds, String address) {
        int httpPort = RealProcessServer.reservePort();
        try {
            var arguments = new java.util.ArrayList<>(TwoMemberCluster.arguments(
                    storage.clusterId(), node, port, seeds, httpPort, address, null));
            arguments.add("--server.address=" + address);
            arguments.add("--server.port=" + httpPort);
            RealProcessServer.releasePort(httpPort);
            return InProcessServer.startPrepared(storage, arguments);
        } finally {
            RealProcessServer.releasePort(httpPort);
        }
    }

    @Test void stopClosesTheDisplacedCaptureAfterTheJetResultExpires(@TempDir Path directory) throws Exception {
        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage);
                var cache = MongoClients.create(storage.cacheUri())) {
            var running = RunningPipeline.started(server, directory, storage);
            var control = running.control();
            String pipeline = running.pipelineId();
            var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(cache.getDatabase(storage.cacheDatabase()));
            var key = new Document("_id.resourceId", pipeline).append("_id.resourceType", "PIPELINE_ACTUATION");
            assertThat(server.stopPublishingObservations()).isOne();
            var original = claims.find(key).first();
            server.endJetRunAndClaim(pipeline);
            assertThat(server.hasLocalCapture(pipeline)).isTrue();

            control.stop(pipeline, false);
            assertThat(server.publishObservationsOnce()).isOne();
            Await.until("the successor to publish STOPPED", READY,
                    () -> control.state(pipeline).filter(PipelineState.STOPPED::equals).isPresent(),
                    () -> String.valueOf(control.state(pipeline)));
            var successor = claims.find(key).first();
            assertThat(successor.getLong("claimGeneration")).isGreaterThan(original.getLong("claimGeneration"));
            assertThat(successor.getLong("executionClaimGeneration")).isEqualTo(original.getLong("claimGeneration"));
            assertThat(server.hasLocalCapture(pipeline)).as("the displaced capture at the STOPPED checkpoint").isFalse();
        }
    }

    @Test void deleteWaitsForStopRecoveryAfterTheCheckpointCommits(@TempDir Path directory) throws Exception {
        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage);
                var configuration = MongoConfigurationDomain.openExisting(
                        new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5)));
                var config = MongoClients.create(storage.configurationUri()); var cache = MongoClients.create(storage.cacheUri())) {
            var running = RunningPipeline.started(server, directory, storage);
            var control = running.control();
            String pipeline = running.pipelineId();
            var artifact = control.artifact(pipeline).orElseThrow();
            var configDb = config.getDatabase(storage.configurationDatabase());
            var mappings = SystemCollections.OPERATOR_GENERATIONS.on(configDb);
            var intents = SystemCollections.PIPELINE_INTENTS.on(configDb);
            var checkpoints = SystemCollections.CACHE_PIPELINE_STATE.on(cache.getDatabase(storage.cacheDatabase()));
            var key = new Document("_id", pipeline);
            var intentStore = configuration.intents();
            assertThat(server.stopPublishingObservations()).isOne();

            StopPermit originalPermit;
            try (var interrupted = server.interruptStopBeforePermitRelease()) {
                control.stop(pipeline, false);
                assertThat(server.publishObservationsOnce()).isOne();
                Await.until("CACHE to commit Stop with the CONFIG permit still held", READY,
                        () -> "STOPPED".equals(checkpoints.find(key).first().getString("stateJson"))
                                && intents.find(key).first().containsKey("stopCompletionPermit"),
                        () -> String.valueOf(checkpoints.find(key).first()));

                originalPermit = intentStore.stopCompletionPermit(intentStore.loadForActuation(pipeline).orElseThrow())
                        .orElseThrow();
                var refusal = control.sourceRequest("DELETE", "/api/artifacts/" + pipeline, null,
                        "\"" + artifact.contentHash() + "\"", 500);
                var error = (Map<?, ?>) JsonReader.parse(refusal.body());
                assertThat(error.get("code")).isEqualTo(IoErrorDefinitions.PIPELINE_INTENT_FENCED.code());
                assertThat(mappings.find(key).first()).containsEntry("phase", "ACTIVE");
                assertThat(control.artifact(pipeline)).contains(artifact);
            }

            server.awaitStopWorkerIdle(pipeline);
            assertThat(server.publishObservationsOnce()).isOne();
            Await.until("Stop recovery to release the permit and retire the reservation", READY,
                    () -> !intents.find(key).first().containsKey("stopCompletionPermit")
                            && !checkpoints.find(key).first().containsKey("stopReservation"),
                    () -> String.valueOf(checkpoints.find(key).first()));
            server.awaitStopWorkerIdle(pipeline);
            server.awaitObservationWorkersIdle();

            var stopped = checkpoints.find(key).first();
            var originalIntent = intentStore.loadForActuation(pipeline).orElseThrow();
            assertThat(intentStore.acquireStopCompletion(originalIntent, originalPermit))
                    .as("a delayed grant for the already retired reservation").isTrue();
            var refusal = control.sourceRequest("DELETE", "/api/artifacts/" + pipeline, null,
                    "\"" + artifact.contentHash() + "\"", 500);
            assertThat(((Map<?, ?>) JsonReader.parse(refusal.body())).get("code"))
                    .isEqualTo(IoErrorDefinitions.PIPELINE_INTENT_FENCED.code());

            assertThat(server.publishObservationsOnce()).isOne();
            server.awaitStopWorkerIdle(pipeline);
            assertThat(intentStore.stopCompletionPermit(originalIntent)).as("the delayed CONFIG permit").isEmpty();
            assertThat(checkpoints.find(key).first()).isEqualTo(stopped);
            control.deleteArtifact(pipeline, artifact.contentHash());
            assertThat(control.artifact(pipeline)).isEmpty();
        }
    }

    @Test void repeatedStopRefusalsRemainVisibleWithoutCountingANewExecutionFailure(@TempDir Path directory)
            throws Exception {
        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage);
                var cache = MongoClients.create(storage.cacheUri())) {
            var running = RunningPipeline.started(server, directory, storage);
            var control = running.control();
            String pipeline = running.pipelineId();
            long before = Await.answered("the initial error count", () -> control.errorCount(pipeline));
            assertThat(server.stopPublishingObservations()).isOne();
            server.awaitObservationWorkersIdle();
            var checkpoints = SystemCollections.CACHE_PIPELINE_STATE.on(cache.getDatabase(storage.cacheDatabase()));
            var key = new Document("_id", pipeline);
            var attempts = new java.util.concurrent.atomic.AtomicInteger();

            try (var held = server.beforeClosingForStop(pipeline, () -> {
                attempts.incrementAndGet();
                throw new io.tapstate.core.common.TapstateException(io.tapstate.spi.store.IoError.STORE_UNAVAILABLE, Map.of(), null);
            })) {
                control.stop(pipeline, false);
                for (int retry = 0; retry < 2; retry++) {
                    assertThat(server.publishObservationsOnce()).isOne();
                    server.awaitStopWorkerIdle(pipeline);
                }
                server.awaitObservationWorkersIdle();
                assertThat(attempts).hasValue(2);
                assertThat(checkpoints.find(key).first())
                        .containsEntry("stateJson", "RUNNING").containsKey("stopReservation");
                var explanation = control.explain(pipeline);
                assertThat(explanation.get("kind")).isEqualTo("CODED_FAILURE");
                assertThat(explanation.get("pending")).isEqualTo(Map.of("reason", "STOP_PENDING"));
                org.junit.jupiter.api.Assertions.assertAll(
                        () -> assertThat(control.errorCount(pipeline)).contains(before),
                        () -> assertThat(control.logs(pipeline)).startsWith("200 ").doesNotContain("entered FAILED"));
            }

            assertThat(server.publishObservationsOnce()).isOne();
            server.awaitStopWorkerIdle(pipeline);
            assertThat(checkpoints.find(key).first())
                    .containsEntry("stateJson", "STOPPED").doesNotContainKey("stopReservation");
        }
    }

    @Test void explainKeepsTheDiagnosisWhenClearingStopRegistersAfterTheObservation(@TempDir Path directory)
            throws Exception {
        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage);
                var config = MongoClients.create(storage.configurationUri())) {
            var running = RunningPipeline.started(server, directory, storage);
            var control = running.control();
            String pipeline = running.pipelineId();
            Await.answered("the running observation", () -> control.observedAt(pipeline));
            assertThat(server.stopPublishingObservationsAndAwaitWorkers()).isOne();
            control.stop(pipeline, true);
            var before = control.explain(pipeline);
            assertThat(before.get("pending")).isEqualTo(Map.of("reason", "STOP_PENDING"));

            var mappings = SystemCollections.OPERATOR_GENERATIONS.on(config.getDatabase(storage.configurationDatabase()));
            var original = new Document("_id", pipeline).append("phase", "ACTIVE");
            var transitionFields = new Document("phase", "REBUILDING").append("operationId", "explain-clearing-stop");
            try (var transition = server.afterExplainObservation(() ->
                    assertThat(mappings.updateOne(original, new Document("$set", transitionFields))
                            .getModifiedCount()).isOne())) {
                var during = control.explain(pipeline);
                assertThat(during.get("state")).isEqualTo("RUNNING");
                assertThat(during.get("kind")).isNotNull().isEqualTo(before.get("kind"));
                assertThat(during.get("pending")).isNull();

                // The same clearing Stop can overlap an authenticated history refresh.
                Instant end = Instant.now();
                var response = control.sourceRequest("GET", "/api/pipelines/" + pipeline
                        + "/metrics/node-history?from=" + end.minusSeconds(120) + "&to=" + end, null, null, 200);
                var history = (Map<?, ?>) JsonReader.parse(response.body());
                assertThat(history.get("status")).isEqualTo("UNAVAILABLE");
                assertThat(history.get("executions")).isEqualTo(List.of());
                assertThat(history.get("points")).isEqualTo(List.of());
                assertThat(history.get("selectedExecution")).isNull();
            } finally {
                mappings.updateOne(new Document("_id", pipeline).append("operationId", "explain-clearing-stop"),
                        new Document("$set", new Document("phase", "ACTIVE").append("operationId", null)));
            }
        }
    }

    @Test void aHeldSourceCloseLeavesTheActualStatePendingWhileAnotherPipelineMoves(@TempDir Path directory)
            throws Exception {
        Path sourceA = Files.createDirectory(directory.resolve("source-a"));
        Path sourceB = Files.createDirectory(directory.resolve("source-b"));
        Path targetA = Files.createDirectory(directory.resolve("target-a"));
        Path targetB = Files.createDirectory(directory.resolve("target-b"));
        try (var storage = PreparedNativeStore.create();
                var server = RealProcessServer.launchingPreparedInJvm(storage.configurationUri(), List.of(
                        "-Xmx768m", "-XX:ActiveProcessorCount=2",
                        "-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=127.0.0.1:0"), port -> List.of())) {
            try {
                server.awaitReady();
            } catch (AssertionError startup) {
                try {
                    var diagnostic = server.attachDebugger();
                    try {
                        for (var thread : diagnostic.allThreads()) {
                            if (!thread.name().equals("main")) continue;
                            thread.suspend();
                            try { startup.addSuppressed(new AssertionError("Server main thread: " + thread.frames())); }
                            finally { thread.resume(); }
                        }
                    } finally { diagnostic.dispose(); }
                } catch (Exception unavailable) { startup.addSuppressed(unavailable); }
                throw startup;
            }
            var vm = server.attachDebugger();
            try {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                var files = new FileEndpoints();
                files.seed(EndpointAddress.uri(sourceA.toString()), TABLE, SeedRows.generated(1));
                files.seed(EndpointAddress.uri(sourceB.toString()), TABLE, SeedRows.generated(1));
                control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
                control.apply(Map.of("source_a.tap.yml", Workspaces.cdcSourceYaml("source_a", sourceA, List.of(TABLE), Map.of()),
                        "source_b.tap.yml", Workspaces.cdcSourceYaml("source_b", sourceB, List.of(TABLE), Map.of()),
                        "target_a.tap.yml", Workspaces.targetYaml("target_a", targetA),
                        "target_b.tap.yml", Workspaces.targetYaml("target_b", targetB),
                        "stop_a.tap.yml", Workspaces.pipelineYaml(A, "source_a", "target_a", List.of(TABLE)),
                        "stop_b.tap.yml", Workspaces.pipelineYaml(B, "source_b", "target_b", List.of(TABLE))));
                control.discoverSchema("source_a", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", sourceA.toString()));
                control.discoverSchema("source_b", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", sourceB.toString()));
                control.lifecycle(A, LifecycleVerb.START);
                control.lifecycle(B, LifecycleVerb.START);
                Await.until("both old executions to deliver their baseline rows", READY,
                        () -> control.recordsOut(A).orElse(0L) >= 1 && control.recordsOut(B).orElse(0L) >= 1
                                && control.observedAt(B).isPresent(),
                        () -> "A=" + control.pipelineStatus(A) + ", B=" + control.pipelineStatus(B));

                try (var client = MongoClients.create(storage.cacheUri()); var config = MongoClients.create(storage.configurationUri())) {
                    var checkpoints = client.getDatabase(new ConnectionString(storage.cacheUri()).getDatabase())
                            .getCollection("pipeline_state");
                    var id = new Document("_id", A);
                    var intents = config.getDatabase(new ConnectionString(storage.configurationUri()).getDatabase())
                            .getCollection("pipeline_intents");
                    var before = checkpoints.find(id).first();
                    var close = vm.classesByName(PROCESSOR)
                            .getFirst().methodsByName("close", "()V").getFirst();
                    assertThat(close.declaringType().classLoader().referenceType().name())
                            .isEqualTo("org.springframework.boot.loader.launch.LaunchedClassLoader");
                    byte[] originalCode = close.bytecodes();
                    var request = vm.eventRequestManager().createBreakpointRequest(close.location());
                    request.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
                    request.enable();
                    control.stop(A, false);
                    var held = awaitOriginalClose(vm);
                    try {
                        request.disable();
                        long entered = System.nanoTime();
                        var during = checkpoints.find(id).first();
                        assertThat(during.getLong("epoch")).isGreaterThan(before.getLong("epoch"));
                        assertThat(during).containsEntry("stateJson", "RUNNING").containsKey("stopReservation");
                        assertThat(during.get("stopReservation", Document.class).getLong("jobId")).isEqualTo(held.jobId());
                        assertThat(intents.find(id).first()).containsEntry("targetState", "STOPPED")
                                .doesNotContainKey("stopCompletionPermit");
                        assertThat(control.explain(A).get("pending")).isEqualTo(Map.of("reason", "STOP_PENDING"));
                        Supplier<Document> checkpoint = () -> checkpoints.find(id).first();
                        for (int step = 0; step < 3; step++) {
                            assertRunningThrough(checkpoint, entered,
                                    Duration.ofSeconds(step == 0 ? 0 : step == 1 ? 12 : 23));
                            proofOfMovement(control, files, sourceB, targetB, step + 2L);
                            assertThat(checkpoints.find(id).first().getString("stateJson")).isEqualTo("RUNNING");
                        }
                        assertRunningThrough(checkpoint, entered, Duration.ofSeconds(30));
                        assertThat(checkpoints.find(id).first().getString("stateJson")).isEqualTo("RUNNING");
                        assertThat(control.explain(A).get("pending")).isEqualTo(Map.of("reason", "STOP_PENDING"));
                        assertThat(close.isObsolete()).isFalse();
                        assertThat(close.bytecodes()).containsExactly(originalCode);
                    } finally {
                        held.events().resume();
                    }
                    Await.until("the held job and capture to finish before STOPPED is published", READY,
                            () -> "STOPPED".equals(checkpoints.find(id).first().getString("stateJson"))
                                    && !checkpoints.find(id).first().containsKey("stopReservation")
                                    && !intents.find(id).first().containsKey("stopCompletionPermit")
                                    && control.state(A).filter(PipelineState.STOPPED::equals).isPresent(),
                            () -> String.valueOf(checkpoints.find(id).first()));
                }
            } finally {
                vm.dispose();
            }
        }
    }

    private record HeldClose(EventSet events, long jobId) { }

    private static HeldClose awaitOriginalClose(VirtualMachine vm) throws Exception {
        long deadline = System.nanoTime() + READY.toNanos();
        while (System.nanoTime() < deadline) {
            EventSet events = vm.eventQueue().remove(1000);
            if (events == null) continue;
            boolean held = false;
            try {
                for (var event : events) {
                    if (!(event instanceof BreakpointEvent hit)) continue;
                    var tasklet = hit.thread().frames().stream()
                            .filter(frame -> frame.location().declaringType().name()
                                    .equals("com.hazelcast.jet.impl.execution.ProcessorTasklet")
                                    && frame.location().method().name().equals("closeProcessor")).findFirst().orElseThrow();
                    var context = (ObjectReference) field(tasklet.thisObject(), "context");
                    var job = (ObjectReference) field(context, "jobConfig");
                    if (!A.equals(((StringReference) field(job, "name")).value())) continue;
                    assertThat(((StringReference) field(context, "vertexName")).value()).isEqualTo("source_a");
                    assertThat(events.suspendPolicy()).isEqualTo(EventRequest.SUSPEND_EVENT_THREAD);
                    held = true;
                    return new HeldClose(events, ((LongValue) field(context, "jobId")).value());
                }
            } finally {
                if (!held) events.resume();
            }
        }
        throw new AssertionError("the original source tasklet did not enter close");
    }

    private static Value field(ObjectReference owner, String name) {
        var field = owner.referenceType().allFields().stream().filter(candidate -> candidate.name().equals(name))
                .findFirst().orElseThrow();
        return owner.getValue(field);
    }

    private static void proofOfMovement(ControlPlane control, FileEndpoints files, Path source, Path target, long id) {
        long before = control.recordsOut(B).orElseThrow();
        Instant observed = control.observedAt(B).orElseThrow();
        files.insert(EndpointAddress.uri(source.toString()), TABLE, List.of(Map.of("id", id, "seq", id)));
        Await.until("independent target, records.out and observedAt to advance", Duration.ofSeconds(7),
                () -> files.fetch(EndpointAddress.uri(target.toString()), TABLE, Map.of("id", id)).isPresent()
                        && control.recordsOut(B).orElse(0L) > before
                        && control.observedAt(B).filter(observed::isBefore).isPresent(),
                () -> String.valueOf(control.pipelineStatus(B)));
    }

    private static void assertRunningThrough(Supplier<Document> checkpoint, long entered, Duration elapsed) {
        Await.until("the held Stop to keep the RUNNING checkpoint through " + elapsed, elapsed, () -> {
            assertThat(checkpoint.get()).containsEntry("stateJson", "RUNNING");
            return System.nanoTime() - entered >= elapsed.toNanos();
        }, () -> String.valueOf(checkpoint.get()));
    }
}
