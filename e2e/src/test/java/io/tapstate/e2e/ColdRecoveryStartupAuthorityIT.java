package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.sun.jdi.LongValue;
import com.sun.jdi.ObjectReference;
import com.sun.jdi.ReferenceType;
import com.sun.jdi.StringReference;
import com.sun.jdi.Value;
import com.sun.jdi.VMDisconnectedException;
import com.sun.jdi.VirtualMachine;
import com.sun.jdi.event.BreakpointEvent;
import com.sun.jdi.event.ClassPrepareEvent;
import com.sun.jdi.event.EventSet;
import com.sun.jdi.request.EventRequest;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.testsupport.DockerGate;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ColdRecoveryStartupAuthorityIT {
    private static final Duration WAIT = Duration.ofSeconds(90);
    private static final List<String> NODES = List.of("node-a", "node-b", "node-c");
    private static final String TABLE = "orders";

    @Test void aColdAllocationLostBeforeStartupIsNeverIssuedAcrossTwoRecoveries(@TempDir Path directory) throws Exception {
        DockerGate.require();
        var lane = ColdClusterRecoveryIT.InitialRead.create(directory, directory, "unissued", "cdc_only");
        // The saved Source can run its own log while this Direct pipeline has no startup authority.
        Files.writeString(lane.reads().resolve("witness-pipeline"), lane.id());
        Consumer<RealProcessServer> archiveStaleWitnesses = process -> archivePreviousBootWitnesses(lane.reads(), process.pid());
        try (var files = new FileEndpoints(); var storage = PreparedNativeStore.create();
                var client = MongoClients.create(storage.cacheUri())) {
            var cache = client.getDatabase(storage.cacheDatabase());
            long original = prepare(E2eConnectorJar.forColdRecovery(directory), files, storage, cache, List.of(lane))
                    .getFirst();
            long originalProfile = profile(cache);
            files.cdc(lane.sourceAddress(), TABLE, CdcOp.INSERT, 1);
            var queue = SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE.on(cache);
            Document unknown;
            Document takeoverCoordinator;
            try (var trace = new StartupTrace(true); var cluster = trace.start(storage, archiveStaleWitnesses)) {
                var hit = trace.awaitHeld();
                var issued = item(queue, lane.id());
                assertThat(issued).containsEntry("cause", "FULL_CLUSTER_RESTART")
                        .containsEntry("state", "STARTING").containsEntry("attempts", 1)
                        .containsEntry("originalExecution", original).containsEntry("successor", original + 1);
                assertThat(profile(cache)).isEqualTo(originalProfile + 1);
                assertThat(trace.started(lane.id())).isZero();
                assertThat(Files.exists(offsetWitness(lane.reads(), hit.process().pid()))).isFalse();
                Document firstCoordinator = coordinator(cache);
                String victim = NODES.stream().filter(node -> cluster.process(node) == hit.process()).findFirst().orElseThrow();
                String holder = firstCoordinator.getString("ownerNodeId");
                trace.silencedCoordinator = cluster.process(holder).pid();
                cluster.process(victim).kill();
                String observer = NODES.stream().filter(node -> !node.equals(victim)).findFirst().orElseThrow();
                takeoverCoordinator = awaitCoordinatorHandoff(cache, firstCoordinator);
                unknown = awaitState(queue, lane.id(), "OUTCOME_UNKNOWN");
                trace.awaitScans(cluster.process(takeoverCoordinator.getString("ownerNodeId")));
                assertThat(unknown).containsEntry("_id", issued.get("_id")).containsEntry("successor", original + 1)
                        .containsEntry("attempts", 1).containsEntry("reason", "startup-outcome-unknown");
                var control = cluster.member(observer);
                assertThat(control.executionGenerationOf(lane.id())).contains(original + 1);
                Await.until("the unknown start to be visible over REST", WAIT,
                        () -> "OUTCOME_UNKNOWN".equals(recovery(restReading(control), lane.id()).get("phase")),
                        control::clusterReading);
                assertNoStartup(trace, cluster, lane, files);
                stop(cluster);
            }
            awaitExpiry(cache);
            try (var trace = new StartupTrace(false); var cluster = trace.start(storage, archiveStaleWitnesses)) {
                Await.until("a fresh profile to pass cold bootstrap", WAIT,
                        () -> profile(cache) > originalProfile + 1 && profileReady(cache), () -> String.valueOf(profile(cache)));
                assertThat(profile(cache)).isEqualTo(originalProfile + 2);
                var current = awaitCoordinatorHandoff(cache, takeoverCoordinator);
                trace.awaitScans(cluster.process(current.getString("ownerNodeId")));
                assertThat(item(queue, lane.id())).isEqualTo(unknown);
                assertThat(cluster.member(NODES.getFirst()).executionGenerationOf(lane.id())).contains(original + 1);
                assertNoStartup(trace, cluster, lane, files);
                System.out.printf("Cold authority: original=%d successor=%d profile=%d phase=OUTCOME_UNKNOWN submissions=%d%n",
                        original, original + 1, profile(cache), trace.started(lane.id()));
            }
        }
    }

    @Test void theOriginalStartupHoldsThePermitAcrossCoordinatorHandoffUntilItsProofArrives(@TempDir Path directory)
            throws Exception {
        DockerGate.require();
        var lanes = new ArrayList<ColdClusterRecoveryIT.InitialRead>();
        for (String id : List.of("cold_a", "cold_b", "cold_c")) {
            var lane = ColdClusterRecoveryIT.InitialRead.create(directory, directory, id, "cdc_only");
            // A saved Source can open the same offset before the Direct reader is ready.
            Files.writeString(lane.reads().resolve("witness-pipeline"), lane.id());
            lanes.add(lane);
        }
        Consumer<RealProcessServer> archiveStaleWitnesses =
                process -> lanes.forEach(lane -> archivePreviousBootWitnesses(lane.reads(), process.pid()));
        try (var files = new FileEndpoints(); var storage = PreparedNativeStore.create();
                var client = MongoClients.create(storage.cacheUri())) {
            var cache = client.getDatabase(storage.cacheDatabase());
            var original = prepare(E2eConnectorJar.forColdRecovery(directory), files, storage, cache, lanes);
            var queue = SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE.on(cache);
            var occupancy = SystemCollections.CACHE_CLUSTER_CAPACITY_OCCUPANCY.on(cache);
            try (var trace = new StartupTrace(false); var cluster = trace.start(storage, archiveStaleWitnesses)) {
                var first = awaitStarting(queue, lanes);
                awaitSource(trace, first);
                trace.holdReceiptExcept = first.id();
                trace.holdSourceExcept = first.id();
                files.cdc(first.sourceAddress(), TABLE, CdcOp.INSERT, 1);
                var hit = trace.awaitHeld();
                var sourceProof = trace.awaitSourceProof();
                assertThat(sourceProof.pipeline()).isEqualTo(hit.pipeline());
                assertThat(sourceProof.job()).isEqualTo(hit.job());
                var pending = lanes.stream().filter(lane -> lane.id().equals(hit.pipeline())).findFirst().orElseThrow();
                var follower = lanes.stream().filter(lane -> lane != first && lane != pending).findFirst().orElseThrow();
                var firstResult = awaitState(queue, first.id(), "RECOVERED");
                var issued = awaitState(queue, pending.id(), "STARTING");
                var waiting = awaitState(queue, follower.id(), "WAITING_PERMIT");
                var reserved = item(occupancy, pending.id());
                long successor = issued.getLong("successor");
                assertThat(reserved.getEmbedded(List.of("reservation", "executionGeneration"), Long.class)).isEqualTo(successor);
                assertThat(reserved.getEmbedded(List.of("submitted", "executionGeneration"), Long.class)).isNotEqualTo(successor);
                assertThat(issued.getEmbedded(List.of("startup", "ready"), List.class)).isNullOrEmpty();
                assertThat(trace.started(first.id())).isEqualTo(1);
                assertThat(trace.started(pending.id())).isEqualTo(1);

                Document previousHolder = coordinator(cache);
                trace.silencedCoordinator = cluster.process(previousHolder.getString("ownerNodeId")).pid();
                var nextHolder = awaitCoordinatorHandoff(cache, previousHolder);
                trace.awaitScans(cluster.process(nextHolder.getString("ownerNodeId")));
                assertThat(coordinator(cache).getString("ownerNodeId")).isEqualTo(nextHolder.getString("ownerNodeId"));
                assertThat(item(queue, pending.id())).isEqualTo(issued);
                assertThat(item(queue, follower.id())).containsEntry("_id", waiting.get("_id"))
                        .containsEntry("state", "WAITING_PERMIT").containsEntry("attempts", 0).doesNotContainKey("successor");
                assertThat(item(occupancy, pending.id())).isEqualTo(reserved);
                assertThat(trace.started(follower.id())).isZero();
                assertThat(files.count(follower.targetAddress(), TABLE)).isEqualTo(1);
                String holder = nextHolder.getString("ownerNodeId");
                var control = cluster.member(holder);
                var cliEndpoint = NODES.stream().filter(node -> !node.equals(holder)).findFirst().orElseThrow();
                assertThat(recovery(restReading(control), pending.id())).containsEntry("phase", "STARTING")
                        .containsEntry("status", "REBUILDING");
                assertThat(recovery(restReading(control), follower.id())).containsEntry("phase", "WAITING_PERMIT")
                        .containsEntry("attempt", 0);
                try (var cli = CliProcess.onAPipe(Map.of("TAPSTATE_PASSWORD", storage.password(),
                                "TAPSTATE_WORKDIR", directory.toString()),
                        "-c", cluster.process(cliEndpoint).baseUrl().toString(), "-u", storage.username(),
                        "cluster", "status", "-o", "json")) {
                    var reading = Await.answered("the CLI to print the complete cluster status", WAIT,
                            () -> cliReading(cli.output()));
                    var rest = restReading(control);
                    assertThat(recovery(reading, pending.id())).isEqualTo(recovery(rest, pending.id()));
                    assertThat(recovery(reading, follower.id())).isEqualTo(recovery(rest, follower.id()));
                }

                trace.holdReceiptExcept = null;
                hit.events().resume();
                awaitSource(trace, pending);
                Await.until("the original submission receipt to become visible before the source proof", WAIT,
                        () -> Long.valueOf(hit.job()).equals(item(occupancy, pending.id())
                                .getEmbedded(List.of("submitted", "job"), Long.class)),
                        () -> String.valueOf(item(occupancy, pending.id())));
                assertThat(item(queue, pending.id()).get("state")).isEqualTo("STARTING");
                assertThat(item(queue, follower.id())).containsEntry("state", "WAITING_PERMIT").doesNotContainKey("successor");
                assertThat(trace.started(follower.id())).isZero();
                trace.holdSourceExcept = null;
                sourceProof.events().resume();
                files.cdc(pending.sourceAddress(), TABLE, CdcOp.INSERT, 1);
                awaitState(queue, pending.id(), "RECOVERED");
                var live = item(occupancy, pending.id());
                assertThat(live.getEmbedded(List.of("submitted", "job"), Long.class)).isEqualTo(hit.job());
                assertThat(live.getEmbedded(List.of("nativeRunning", "job"), Long.class)).isEqualTo(hit.job());
                assertThat(live.get("receiptCount")).isEqualTo(1L);
                assertThat(live.getEmbedded(List.of("reservation", "demand"), Document.class))
                        .isEqualTo(reserved.getEmbedded(List.of("reservation", "demand"), Document.class));
                awaitSource(trace, follower);
                files.cdc(follower.sourceAddress(), TABLE, CdcOp.INSERT, 1);
                awaitState(queue, follower.id(), "RECOVERED");
                assertThat(item(queue, first.id())).isEqualTo(firstResult);
                for (int index = 0; index < lanes.size(); index++) {
                    var lane = lanes.get(index);
                    long previous = original.get(index);
                    assertThat(trace.started(lane.id())).as(lane.id()).isEqualTo(1);
                    assertThat(item(queue, lane.id())).containsEntry("originalExecution", previous)
                            .containsEntry("successor", previous + 1).containsEntry("attempts", 1);
                    Await.until(lane.id() + " to deliver the next CDC row", WAIT,
                            () -> files.fetch(lane.targetAddress(), TABLE, Map.of("id", 5L)).isPresent(),
                            () -> String.valueOf(item(queue, lane.id())));
                }
                System.out.printf("Cold permit: owner=%s->%s job=%d successor=%d submissions=%s%n",
                        previousHolder.get("ownerNodeId"), holder, hit.job(), successor, trace.submissions);
            }
        }
    }

    private static List<Long> prepare(byte[] connector, FileEndpoints files, PreparedNativeStore storage,
            MongoDatabase cache, List<ColdClusterRecoveryIT.InitialRead> lanes) {
        var generations = new ArrayList<Long>();
        try (var original = PartitionableCluster.startPrepared(storage, NODES)) {
            original.awaitMembers(NODES.getFirst(), NODES.size());
            var control = original.member(NODES.getFirst());
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);
            var channels = SystemCollections.DIRECT_CHANNEL_OFFSETS.on(cache);
            for (var lane : lanes) {
                lane.start(control, files, Map.of());
                Await.until(lane.id() + " to open its original source", WAIT,
                        () -> NODES.stream().anyMatch(node -> sawOffset(lane, original.process(node).pid(), 3)),
                        () -> control.state(lane.id()) + " " + control.failure(lane.id()));
                files.cdc(lane.sourceAddress(), TABLE, CdcOp.INSERT, 1);
                var acked = new Document("_id.scope.pipelineId", lane.id())
                        .append("cursor.sinkAcked.sequence", new Document("$gt", 0L));
                Await.until(lane.id() + " to durably acknowledge its original CDC row", WAIT,
                        () -> channels.countDocuments(acked) == 1, () -> control.failure(lane.id()).toString());
                assertThat(files.count(lane.targetAddress(), TABLE)).isEqualTo(1);
                generations.add(control.executionGenerationOf(lane.id()).orElseThrow());
            }
            stop(original);
        }
        awaitExpiry(cache);
        return generations;
    }

    private static void stop(PartitionableCluster cluster) {
        NODES.forEach(node -> {
            if (cluster.process(node).isAlive()) cluster.process(node).kill();
        });
    }

    private static void awaitExpiry(MongoDatabase cache) {
        var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(cache);
        var profiles = SystemCollections.CACHE_CLUSTER_EXECUTION_PROFILES.on(cache);
        var live = new Document("$expr", new Document("$gt", List.of("$leaseUntil", "$$NOW")));
        var expired = new Document("$expr", new Document("$lte", List.of("$authorizationUntil", "$$NOW")));
        Await.until("all original cluster and workload authorities to expire", WAIT,
                () -> claims.countDocuments(live) == 0 && profiles.countDocuments(expired) == 1,
                () -> "live claims = " + claims.countDocuments(live));
    }

    private static long profile(MongoDatabase cache) {
        return SystemCollections.CACHE_CLUSTER_EXECUTION_PROFILES.on(cache).find().first().getLong("profileGeneration");
    }

    private static boolean profileReady(MongoDatabase cache) {
        var row = SystemCollections.CACHE_CLUSTER_EXECUTION_PROFILES.on(cache).find().first();
        return row.get("profileGeneration").equals(row.get("bootstrapReadyGeneration"));
    }

    private static Document coordinator(MongoDatabase cache) {
        return SystemCollections.CACHE_WORKLOAD_CLAIMS.on(cache).find(new Document("_id.resourceType", "CLUSTER_RECOVERY"))
                .first();
    }

    private static Document awaitCoordinatorHandoff(MongoDatabase cache, Document previous) {
        return Await.answered("a different process to acquire recovery coordination", WAIT,
                () -> Optional.ofNullable(coordinator(cache)).filter(row -> !previous.get("ownerBootId").equals(row.get("ownerBootId"))));
    }

    private static Document item(MongoCollection<Document> collection, String pipeline) {
        return collection.find(new Document("scope.pipelineId", pipeline)).first();
    }

    private static Document restReading(ControlPlane control) {
        String response = control.clusterReading();
        assertThat(response).startsWith("200 ");
        return Document.parse(response.substring(4));
    }

    private static Optional<Document> cliReading(String output) {
        int start = output.indexOf('{');
        int end = output.lastIndexOf('}');
        if (start < 0 || end < start) return Optional.empty();
        try {
            return Optional.of(Document.parse(output.substring(start, end + 1)));
        } catch (org.bson.json.JsonParseException incomplete) {
            return Optional.empty();
        }
    }

    private static Document recovery(Document reading, String pipeline) {
        return reading.getList("pipelines", Document.class, List.of()).stream()
                .filter(row -> pipeline.equals(row.getString("pipelineId")))
                .map(row -> row.get("recovery", Document.class)).findFirst().orElseGet(Document::new);
    }

    private static Document awaitState(MongoCollection<Document> queue, String id, String state) {
        return Await.answered(id + " to reach " + state, WAIT,
                () -> Optional.ofNullable(item(queue, id)).filter(row -> state.equals(row.getString("state"))));
    }

    private static ColdClusterRecoveryIT.InitialRead awaitStarting(MongoCollection<Document> queue,
            List<ColdClusterRecoveryIT.InitialRead> lanes) {
        return Await.answered("the first cold item to start", WAIT, () -> lanes.stream().filter(lane -> {
            var row = item(queue, lane.id());
            return row != null && "STARTING".equals(row.get("state"));
        }).findFirst());
    }

    private static void assertNoStartup(StartupTrace trace, PartitionableCluster cluster,
            ColdClusterRecoveryIT.InitialRead lane, FileEndpoints files) {
        assertThat(trace.started(lane.id())).isZero();
        assertThat(NODES).noneMatch(node -> Files.exists(offsetWitness(lane.reads(), cluster.process(node).pid())));
        assertThat(files.count(lane.targetAddress(), TABLE)).isEqualTo(1);
    }

    private static void awaitSource(StartupTrace trace, ColdClusterRecoveryIT.InitialRead lane) {
        Await.until(lane.id() + " to open its original offset in the cold generation", WAIT,
                () -> trace.observers.stream().anyMatch(observer -> sawOffset(lane, observer.process().pid(), 4)),
                () -> "submissions = " + trace.started(lane.id()));
    }

    static void archivePreviousBootWitnesses(Path reads, long pid) {
        var previous = List.of("offsets-", "reads-", "other-offsets-", "other-reads-").stream()
                .map(prefix -> reads.resolve(prefix + pid + ".tsv"))
                .filter(Files::exists)
                .toList();
        if (previous.isEmpty()) {
            return;
        }
        try {
            var archiveRoot = Files.createDirectories(reads.resolveSibling(reads.getFileName() + "-previous-boots"));
            var archive = Files.createTempDirectory(archiveRoot, "boot-");
            for (Path ledger : previous) {
                Files.move(ledger, archive.resolve(ledger.getFileName()));
            }
        } catch (IOException failed) {
            throw new UncheckedIOException(failed);
        }
    }

    static Path offsetWitness(Path reads, long pid) {
        return reads.resolve("offsets-" + pid + ".tsv");
    }

    private static boolean sawOffset(ColdClusterRecoveryIT.InitialRead lane, long pid, long expected) {
        var log = offsetWitness(lane.reads(), pid);
        try {
            return Files.exists(log) && Files.readAllLines(log).stream()
                    .anyMatch(line -> line.endsWith("\toffsets\t" + TABLE + "\t" + expected));
        } catch (IOException failed) {
            throw new UncheckedIOException(failed);
        }
    }

    /** Counts the real Engine entry independently of durable recovery bookkeeping. Only a selected worker is held. */
    private static final class StartupTrace implements AutoCloseable {
        private static final String ADMISSION = "io.tapstate.app.DurableClusterRebuildAdmission";
        private static final String ENGINE = "io.tapstate.runtime.engine.Engine";
        private static final String SUBMIT_RUN_SIGNATURE =
                "(Ljava/lang/String;Lcom/hazelcast/jet/core/DAG;Ljava/util/Map;"
                + "Lio/tapstate/runtime/engine/nest/NestSettings;Ljava/io/Serializable;"
                + "Lio/tapstate/runtime/engine/OperatorRunManifest;"
                + "Lio/tapstate/core/lifecycle/PipelineNodeMetrics$Definition;ZLjava/lang/String;)"
                + "Lio/tapstate/runtime/engine/Engine$Run;";
        private static final String CAPACITY = "io.tapstate.adapters.mongostore.MongoCacheClusterCapacityStore";
        private static final String QUEUE = "io.tapstate.adapters.mongostore.MongoCacheClusterRecoveryStore";
        private static final Map<String, List<String>> METHODS = Map.of(
                ADMISSION, List.of("awaitingStartup", "distribute"),
                ENGINE, List.of("submitRun"),
                CAPACITY, List.of("recordSubmitted"),
                QUEUE, List.of("coordinate", "sourceReady"));

        private final List<Observer> observers = new ArrayList<>();
        private final ConcurrentLinkedQueue<String> submissions = new ConcurrentLinkedQueue<>();
        private final Map<Long, AtomicInteger> scans = new ConcurrentHashMap<>();
        private final AtomicReference<Held> held = new AtomicReference<>();
        private final AtomicReference<Held> heldSource = new AtomicReference<>();
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final boolean holdBeforeStartup;
        private volatile String holdReceiptExcept;
        private volatile String holdSourceExcept;
        private volatile long silencedCoordinator;

        StartupTrace(boolean holdBeforeStartup) {
            this.holdBeforeStartup = holdBeforeStartup;
        }

        PartitionableCluster start(PreparedNativeStore storage) {
            return start(storage, process -> {});
        }

        /** Runs the callback while JDWP holds the new JVM, before debugger attachment can resume it. */
        PartitionableCluster start(PreparedNativeStore storage, Consumer<RealProcessServer> whileSuspended) {
            return PartitionableCluster.startPreparedWithBreakpoints(storage, NODES, process -> {
                whileSuspended.accept(process);
                attach(process);
            });
        }

        long started(String pipeline) {
            check();
            return submissions.stream().filter(pipeline::equals).count();
        }

        void awaitScans(RealProcessServer coordinator) {
            var count = scans.computeIfAbsent(coordinator.pid(), ignored -> new AtomicInteger());
            int before = count.get();
            Await.until("the active coordinator to run three more queue scans", WAIT, () -> {
                check();
                return count.get() >= before + 3;
            }, () -> "scans before=" + before + ", current=" + count.get());
        }

        Held awaitHeld() {
            return Await.answered("the selected cold startup boundary", WAIT, () -> {
                check();
                return Optional.ofNullable(held.get());
            });
        }

        Held awaitSourceProof() {
            return Await.answered("the matching source proof to reach publication", WAIT, () -> {
                check();
                return Optional.ofNullable(heldSource.get());
            });
        }

        private void attach(RealProcessServer process) {
            Await.until("the owned process to expose its debug listener", WAIT,
                    () -> output(process).contains("Listening for transport dt_socket at address:"),
                    () -> process.output().toString());
            try {
                var debugger = process.attachDebugger();
                for (String type : METHODS.keySet()) {
                    var prepare = debugger.eventRequestManager().createClassPrepareRequest();
                    prepare.addClassFilter(type);
                    prepare.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
                    prepare.enable();
                    debugger.classesByName(type).forEach(loaded -> arm(debugger, loaded));
                }
                observers.add(new Observer(process, debugger));
                Thread.ofVirtual().name("cold-recovery-witness-" + process.pid()).start(() -> observe(process, debugger));
            } catch (Exception problem) {
                throw new AssertionError("Could not arm the cold recovery witness", problem);
            }
        }

        private static void arm(VirtualMachine vm, ReferenceType type) {
            for (String name : METHODS.get(type.name())) {
                // Every public submitRun overload delegates here. This probe excludes submit and submitTracked.
                var method = name.equals("submitRun")
                        ? type.methodsByName(name, SUBMIT_RUN_SIGNATURE).getFirst()
                        : type.methodsByName(name).getFirst();
                var request = vm.eventRequestManager().createBreakpointRequest(method.location());
                request.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
                request.enable();
            }
        }

        private void observe(RealProcessServer process, VirtualMachine debugger) {
            try {
                while (true) {
                    var events = debugger.eventQueue().remove();
                    boolean keep = false;
                    for (var event : events) {
                        if (event instanceof ClassPrepareEvent preparing) arm(debugger, preparing.referenceType());
                        if (event instanceof BreakpointEvent hit) {
                            var method = hit.location().method().name();
                            var arguments = hit.thread().frame(0).getArgumentValues();
                            switch (method) {
                                case "submitRun" -> submissions.add(((StringReference) arguments.getFirst()).value());
                                case "coordinate" -> scans.computeIfAbsent(process.pid(), ignored -> new AtomicInteger())
                                        .incrementAndGet();
                                case "awaitingStartup" -> {
                                    if (holdBeforeStartup)
                                        keep = held.compareAndSet(null, new Held(process, events, null, 0));
                                }
                                case "distribute" -> {
                                    if (silencedCoordinator == process.pid()) hit.thread().forceEarlyReturn(debugger.mirrorOfVoid());
                                }
                                case "recordSubmitted", "sourceReady" -> {
                                    boolean submission = method.equals("recordSubmitted");
                                    var except = submission ? holdReceiptExcept : holdSourceExcept;
                                    if (except != null) {
                                        var scope = field((ObjectReference) arguments.getFirst(), "scope");
                                        var pipeline = ((StringReference) field((ObjectReference) scope, "pipelineId")).value();
                                        if (!except.equals(pipeline)) {
                                            long job = ((LongValue) arguments.get(2)).value();
                                            var pending = submission ? held : heldSource;
                                            keep = pending.compareAndSet(null, new Held(process, events, pipeline, job));
                                        }
                                    }
                                }
                                default -> throw new AssertionError(method);
                            }
                        }
                    }
                    if (!keep) events.resume();
                }
            } catch (VMDisconnectedException stopped) {
                // The fault kills a member while its event is held.
            } catch (Exception | AssertionError problem) {
                failure.set(problem);
            }
        }

        private static Value field(ObjectReference object, String name) {
            return object.getValue(object.referenceType().fieldByName(name));
        }

        private static String output(RealProcessServer process) {
            try {
                return Files.readString(process.output());
            } catch (IOException failed) {
                throw new UncheckedIOException(failed);
            }
        }

        private void check() {
            if (failure.get() != null) throw new AssertionError("The cold recovery witness failed", failure.get());
        }

        @Override public void close() {
            for (var observer : observers) {
                try {
                    observer.debugger().dispose();
                } catch (VMDisconnectedException stopped) {
                    // The observed process has already exited.
                }
            }
            check();
        }

        record Observer(RealProcessServer process, VirtualMachine debugger) {}
        record Held(RealProcessServer process, EventSet events, String pipeline, long job) {}
    }
}
