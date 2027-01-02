package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.sun.jdi.ObjectReference;
import com.sun.jdi.StringReference;
import com.sun.jdi.VirtualMachine;
import com.sun.jdi.event.BreakpointEvent;
import com.sun.jdi.request.EventRequest;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.spi.store.SrsConsumerId;
import io.tapstate.testsupport.DockerGate;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class SrsLogJobRecoveryIT {
    private static final Duration WAIT = Duration.ofSeconds(90);
    static final String SOURCE = "log_recovery_input";
    static final String A = "orders";
    static final String B = "inventory";
    static final List<String> TABLES = List.of(A, B);

    enum Cut { BETWEEN_TABLE_APPENDS, BEFORE_SOURCE_CHECKPOINT }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Cut.class)
    void mixedConnectorBatchRecoversWithoutAdvancingPastAnUncommittedTable(Cut cut) throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var fixture = new Fixture()) {
            String chain;
            Document checkpointAtCrash;
            Map<String, Long> confirmed;
            long firstSequence;
            Marker first;
            Marker second;
            try (var process = fixture.debuggableProcess()) {
                var control = fixture.configure(process);
                chain = fixture.warm(control);
                for (String table : TABLES) control.lifecycle(pipeline(table), LifecycleVerb.PAUSE);
                Await.until("both consumers to be paused with their original target ACKs", WAIT,
                        () -> TABLES.stream().allMatch(table -> control.state(pipeline(table)).filter(PipelineState.PAUSED::equals).isPresent()),
                        () -> TABLES.stream().map(table -> control.state(pipeline(table))).toList().toString());
                confirmed = fixture.confirmed(chain);
                var vm = process.attachDebugger();
                var request = vm.eventRequestManager().createBreakpointRequest(cut == Cut.BETWEEN_TABLE_APPENDS
                        ? vm.classesByName("io.tapstate.runtime.srs.CdcPhase").getFirst().methodsByName("admitDurable").getFirst().location()
                        : vm.classesByName("io.tapstate.runtime.srs.SrsCaptureWriter").getFirst().methodsByName("checkpointAt").getFirst().location());
                request.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
                request.enable();
                fixture.writeMixedBatch(300, 48);
                var held = awaitMixedBatch(vm, request, cut);
                first = held.first();
                second = held.second();
                try {
                    checkpointAtCrash = fixture.checkpoint(chain);
                    var committedFirst = fixture.marks(chain, first);
                    var committedSecond = fixture.marks(chain, second);
                    assertThat(committedFirst).as("the first table append was durable before the crash").hasSize(1);
                    assertThat(committedSecond).as("the second table append at the chosen crash boundary")
                            .hasSize(cut == Cut.BETWEEN_TABLE_APPENDS ? 0 : 1);
                    firstSequence = logSequence(committedFirst.getFirst());
                    assertThat(frontier(checkpointAtCrash, first.table())).isLessThan(firstSequence);
                    assertThat(fixture.confirmed(chain)).isEqualTo(confirmed);
                    System.out.printf("SRS mixed batch crash %s callbackRows=%d first=%s second=%s%n",
                            cut, held.rows(), first, second);
                    process.kill();
                } finally {
                    if (process.isAlive()) held.events().resume();
                }
            }
            assertThat(fixture.checkpoint(chain)).isEqualTo(checkpointAtCrash);
            fixture.writeMixedBatch(4);
            try (var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
                var control = new ControlPlane(process.baseUrl());
                fixture.storage.loginAndAwaitBusiness(control);
                Await.until("the original batch and downtime batch to reach the retained table logs", WAIT,
                        () -> fixture.marks(chain, first).size() >= 2 && !fixture.marks(chain, second).isEmpty()
                                && TABLES.stream().allMatch(table -> !fixture.marks(chain, table, 4).isEmpty()),
                        () -> fixture.documents.chain(chain).toJson());
                var replay = fixture.marks(chain, first);
                assertThat(replay).as("the first table was re-delivered from the original token").hasSize(2);
                assertThat(logSequence(replay.getLast())).isGreaterThan(firstSequence);
                assertThat(replay.getFirst().getLong("ts")).isEqualTo(replay.getLast().getLong("ts"));
                assertThat(fixture.marks(chain, second)).hasSize(cut == Cut.BETWEEN_TABLE_APPENDS ? 1 : 2);
                for (String table : TABLES) {
                    var floor = fixture.marks(chain, table.equals(first.table()) ? first : second).getFirst();
                    var ceiling = fixture.marks(chain, table, 4).getLast();
                    var actual = fixture.events.find(new Document("_id.ring", SrsRingbuffer.ringName(chain, table))
                                    .append("_id.seq", new Document("$gte", logSequence(floor)).append("$lte", logSequence(ceiling))))
                            .sort(new Document("_id.seq", 1)).map(SrsLogJobRecoveryIT::logSequence).into(new ArrayList<>());
                    assertThat(actual).containsExactlyElementsOf(
                            java.util.stream.LongStream.rangeClosed(logSequence(floor), logSequence(ceiling)).boxed().toList());
                    control.lifecycle(pipeline(table), LifecycleVerb.RESUME);
                }
                fixture.awaitTargets(control, chain, 4, confirmed);
                assertThat(fixture.documents.miningChainIds()).containsExactly(chain);
            }
        }
    }

    @Test
    void twoConcurrentStartupRoundsShareOneWriterAndPreserveQuietAndActiveReaders() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var fixture = new Fixture()) {
            String chain;
            try (var starter = Tiers.REAL_PROCESS.launch(fixture.storage)) {
                chain = fixture.warm(fixture.configure(starter));
            }
            String capture = fixture.documents.chain(chain).getString("captureId");
            var oldClaim = fixture.claim(capture);
            var previous = fixture.confirmed(chain);
            var seeds = ServerHandle.privateStagingDirectory();
            try {
                Files.copy(ConnectorJars.pathFor("mongodb"), seeds.resolve("mongodb-connector.jar"));
                restartBothMembers(fixture, chain, capture, oldClaim, previous, seeds);
            } finally {
                ServerHandle.discardStagingDirectory(seeds);
            }
        }
    }

    private static void restartBothMembers(Fixture fixture, String chain, String capture, Document oldClaim,
            Map<String, Long> previous, java.nio.file.Path seeds) throws Exception {
        for (int id : List.of(3, 4)) {
            Document previousClaim = oldClaim;
            if (id == 4) fixture.writeMixedBatch(id);
            try (var cluster = TwoMemberCluster.startPreparedWithSeeds(fixture.storage, seeds)) {
                var control = cluster.first();
                Await.until("exactly one SRS log Job to start on the two quiet members", WAIT,
                        () -> startedLogJobs(cluster, chain) == 1
                                && !fixture.claim(capture).getString("ownerBootId").equals(previousClaim.getString("ownerBootId")),
                        () -> "start count = " + startedLogJobs(cluster, chain) + ", claim = " + fixture.claim(capture));
                if (id == 3) {
                    assertThat(fixture.confirmed(chain)).isEqualTo(previous);
                    fixture.writeMixedBatch(id);
                }
                var owned = fixture.claim(capture);
                assertThat(owned.getLong("claimGeneration")).isGreaterThan(previousClaim.getLong("claimGeneration"));
                assertThat(fixture.documents.captureLeaseUntil(fixture.storage.clusterId(), capture)).isAfter(java.time.Instant.now());
                fixture.awaitTargets(control, chain, id, previous);
                assertThat(fixture.documents.miningChainIds()).containsExactly(chain);
                assertThat(fixture.documents.chain(chain).getString("captureId")).isEqualTo(capture);
                assertThat(fixture.claim(capture)).containsEntry("ownerBootId", owned.getString("ownerBootId"))
                        .containsEntry("claimGeneration", owned.getLong("claimGeneration"));
                assertThat(startedLogJobs(cluster, chain)).isOne();
                oldClaim = owned;
                previous = fixture.confirmed(chain);
            }
        }
    }

    private static long startedLogJobs(TwoMemberCluster cluster, String chain) {
        var name = "Start executing job 'tapstate.srs.log." + chain + "'";
        return List.of(TwoMemberCluster.NODE_A, TwoMemberCluster.NODE_B).stream().mapToLong(node -> {
            try (var lines = Files.lines(cluster.processCarrying(node).output())) {
                return lines.filter(line -> line.contains(name)).count();
            } catch (java.io.IOException failure) {
                throw new java.io.UncheckedIOException(failure);
            }
        }).sum();
    }

    record Marker(String table, int id) {}

    record HeldBatch(com.sun.jdi.event.EventSet events, Marker first, Marker second, int rows) {}

    private static HeldBatch awaitMixedBatch(VirtualMachine vm, com.sun.jdi.request.BreakpointRequest request,
            Cut cut) throws Exception {
        return awaitMixedBatch(vm, request, cut, null, null);
    }

    static HeldBatch awaitMixedBatch(VirtualMachine vm, com.sun.jdi.request.BreakpointRequest request,
            Cut cut, String expectedFirst, String expectedSecond) throws Exception {
        long deadline = System.nanoTime() + WAIT.toNanos();
        int observed = 0;
        int longest = 0;
        while (System.nanoTime() < deadline) {
            var events = vm.eventQueue().remove(1000);
            if (events == null) continue;
            for (var event : events) {
                if (!(event instanceof BreakpointEvent hit) || !request.equals(hit.request())) continue;
                var thread = hit.thread();
                String currentTable = cut == Cut.BETWEEN_TABLE_APPENDS
                        ? ((StringReference) thread.frame(0).getArgumentValues().get(1)).value() : null;
                var batch = thread.frames().stream().filter(frame -> frame.location().declaringType().name()
                        .equals("io.tapstate.runtime.srs.SrsCaptureWriter") && frame.location().method().name().equals("append"))
                        .findFirst().orElse(null);
                if (batch == null) continue;
                var list = (ObjectReference) batch.getArgumentValues().getFirst();
                var size = (com.sun.jdi.IntegerValue) call(list, thread, "size", "()I", List.of());
                observed++;
                longest = Math.max(longest, size.value());
                if (size.value() < 2) continue;
                var first = (ObjectReference) call(list, thread, "get", "(I)Ljava/lang/Object;", List.of(vm.mirrorOf(0)));
                String firstTable = table(first);
                int firstId = oid(first, vm, thread);
                if (firstTable.equals(currentTable) || firstId < 300
                        || expectedFirst != null && !firstTable.equals(expectedFirst)) continue;
                for (int i = 1; i < size.value(); i++) {
                    var next = (ObjectReference) call(list, thread, "get", "(I)Ljava/lang/Object;", List.of(vm.mirrorOf(i)));
                    String nextTable = table(next);
                    if (!firstTable.equals(nextTable) && (expectedSecond == null || expectedSecond.equals(nextTable)))
                        return new HeldBatch(events, new Marker(firstTable, firstId), new Marker(nextTable, oid(next, vm, thread)), size.value());
                }
            }
            events.resume();
        }
        throw new AssertionError("the original MongoDB PDK did not deliver the two tables in one callback at "
                + cut + ", observed=" + observed + ", largest callback=" + longest);
    }

    private static com.sun.jdi.Value call(ObjectReference object, com.sun.jdi.ThreadReference thread,
            String name, String signature, List<? extends com.sun.jdi.Value> arguments) throws Exception {
        var method = object.referenceType().methodsByName(name, signature).getFirst();
        return object.invokeMethod(thread, method, arguments, ObjectReference.INVOKE_SINGLE_THREADED);
    }

    private static String table(ObjectReference event) {
        return ((StringReference) event.getValue(event.referenceType().fieldByName("src"))).value();
    }

    private static int oid(ObjectReference event, VirtualMachine vm, com.sun.jdi.ThreadReference thread) throws Exception {
        var image = (ObjectReference) event.getValue(event.referenceType().fieldByName("after"));
        String field = "oid";
        if (image == null) {
            image = (ObjectReference) event.getValue(event.referenceType().fieldByName("before"));
            field = "_id";
        }
        var value = (ObjectReference) call(image, thread, "get", "(Ljava/lang/Object;)Ljava/lang/Object;", List.of(vm.mirrorOf(field)));
        assertThat(value.referenceType().name()).isEqualTo("io.tapstate.core.event.ConvertedValue");
        var kind = (StringReference) value.getValue(value.referenceType().fieldByName("valueKind"));
        assertThat(kind.value()).isEqualTo("Int32");
        var number = (ObjectReference) value.getValue(value.referenceType().fieldByName("value"));
        return ((com.sun.jdi.IntegerValue) call(number, thread, "intValue", "()I", List.of())).value();
    }

    static Document storedInt32(int value) {
        return new Document("__tapstate_carried", (long) value).append("__tapstate_valueKind", "Int32");
    }

    static int readInt32(Document image, String field) {
        var marker = image.get(field, Document.class);
        if (!"Int32".equals(marker.getString("__tapstate_valueKind"))) throw new AssertionError("expected Int32");
        return Math.toIntExact(marker.getLong("__tapstate_carried"));
    }

    static long logSequence(Document event) { return event.get("_id", Document.class).getLong("seq"); }

    static long frontier(Document checkpoint, String table) {
        return checkpoint.getList("tables", Document.class).stream().filter(row -> table.equals(row.getString("table")))
                .findFirst().orElseThrow().getLong("sequence");
    }

    static String pipeline(String table) { return "copy_" + table; }

    static final class Fixture implements AutoCloseable {
        final PreparedNativeStore storage = PreparedNativeStore.create().retainingConnectorDirectory();
        final String name = "srs_recovery_" + UUID.randomUUID().toString().substring(0, 8);
        final String inputUri;
        final String outputUri = SharedMongo.replicaSetUrl(name + "_out");
        final MongoClient sourceClient;
        final MongoClient targetClient = MongoClients.create(outputUri);
        final MongoClient cacheClient = MongoClients.create(storage.cacheUri());
        final MongoDatabase source;
        final MongoDatabase target = targetClient.getDatabase(name + "_out");
        final MongoDatabase cache = cacheClient.getDatabase(storage.cacheDatabase());
        final MongoCollection<Document> events = cache.getCollection("srs_events");
        final StoreDocuments documents = StoreDocuments.nativeSrsAt(storage.cacheUri());
        final Map<String, String> workspace = new java.util.LinkedHashMap<>();

        Fixture() { this(SharedMongo::replicaSetUrl); }

        Fixture(java.util.function.Function<String, String> sourceUri) {
            inputUri = sourceUri.apply(name + "_in");
            sourceClient = MongoClients.create(inputUri);
            source = sourceClient.getDatabase(name + "_in");
        }

        RealProcessServer debuggableProcess() {
            var process = RealProcessServer.launchingPreparedInJvm(storage.configurationUri(), List.of("-Xmx768m",
                    "-XX:ActiveProcessorCount=2", "-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=127.0.0.1:0"),
                    storage.connectorDirectory(), port -> List.of("--tapstate.cluster.id=" + storage.clusterId(),
                            "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2"));
            process.awaitReady();
            return process;
        }

        private Map<String, String> sourceAliases = Map.of();

        ControlPlane configureWithSourceAlias(ServerHandle process, String table, String alias) {
            sourceAliases = Map.of(table, alias);
            return configure(process);
        }

        ControlPlane configure(ServerHandle process) {
            return configure(process, Map.of());
        }

        ControlPlane configure(ServerHandle process, Map<String, String> tableSources) {
            return configure(process, tableSources, false);
        }

        ControlPlane configure(ServerHandle process, Map<String, String> tableSources, boolean preImage) {
            for (String table : TABLES) source.getCollection(table).insertOne(row(1, "snapshot"));
            var control = new ControlPlane(process.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
            selection(TABLES);
            if (preImage) {
                workspace.computeIfPresent("input.tap.yml",
                        (file, yaml) -> yaml.replace("isUri: true", "isUri: true, preImage: true"));
            }
            var peerSources = Set.copyOf(tableSources.values());
            for (String peer : peerSources) workspace.put(peer + ".tap.yml", workspace.get("input.tap.yml")
                    .replace("id: " + SOURCE, "id: " + peer));
            workspace.put("output.tap.yml", """
                    version: tapstate/v1
                    kind: source
                    id: log_recovery_output
                    connector: mongodb
                    config: { uri: "%s" }
                    """.formatted(outputUri));
            for (String table : TABLES) workspace.put(pipeline(table) + ".tap.yml", """
                    version: tapstate/v1
                    kind: pipeline
                    id: %s
                    source: [{ id: %s, srs: true%s }]
                    settings: { read_mode: snapshot_and_cdc }
                    serve:
                      from: %s
                      sync: [{ source: log_recovery_output }]
                    """.formatted(pipeline(table), tableSources.getOrDefault(table, SOURCE),
                            sourceAliases.containsKey(table) ? ", as: " + sourceAliases.get(table) : "", table));
            control.apply(workspace);
            var schemaConfig = preImage
                    ? Map.<String, Object>of("uri", inputUri, "database", source.getName(), "preImage", true)
                    : Map.<String, Object>of("uri", inputUri, "database", source.getName());
            control.discoverSchema(SOURCE, "mongodb", schemaConfig);
            for (String peer : peerSources) control.discoverSchema(peer, "mongodb", schemaConfig);
            for (String table : TABLES) control.lifecycle(pipeline(table), LifecycleVerb.START);
            return control;
        }

        void selection(List<String> tables) {
            workspace.put("input.tap.yml", """
                    version: tapstate/v1
                    kind: source
                    id: %s
                    connector: mongodb
                    config: { uri: "%s", database: %s, isUri: true }
                    mode: cdc
                    tables: [%s]
                    """.formatted(SOURCE, inputUri, source.getName(), String.join(", ", tables)));
        }

        String warm(ControlPlane control) {
            Await.until("both initial Copy snapshots", WAIT, () -> TABLES.stream().allMatch(
                    table -> target.getCollection(table).countDocuments(new Document("oid", 1)) == 1),
                    () -> TABLES.stream().map(table -> control.failure(pipeline(table))).toList().toString());
            String chain = documents.miningChainIds().iterator().next();
            writeMixedBatch(2);
            awaitTargets(control, chain, 2, Map.of(A, -1L, B, -1L));
            Await.until("the pre-fault marker to have a durable source checkpoint", WAIT,
                    () -> TABLES.stream().allMatch(table -> frontier(checkpoint(chain), table) >= sequence(chain, table)),
                    () -> documents.chain(chain).toJson());
            return chain;
        }

        void writeMixedBatch(int id) { writeMixedBatch(id, 1); }

        void writeMixedBatch(int id, int pairs) {
            try (var session = sourceClient.startSession()) {
                session.withTransaction(() -> {
                    for (int current = id; current < id + pairs; current++) {
                        for (String table : TABLES) source.getCollection(table).insertOne(session, row(current, "mixed-" + current));
                    }
                    return null;
                });
            }
        }

        Document checkpoint(String chain) { return documents.chain(chain).get("checkpoint", Document.class); }

        Document claim(String capture) {
            return cache.getCollection("workload_claims").find(new Document("_id.clusterId", storage.clusterId())
                    .append("_id.resourceType", "CAPTURE").append("_id.resourceId", capture)).first();
        }

        private List<Document> marks(String chain, Marker marker) { return marks(chain, marker.table(), marker.id()); }

        List<Document> marks(String chain, String table, int id) {
            return events.find(new Document("_id.ring", SrsRingbuffer.ringName(chain, table)).append("after.oid", storedInt32(id)))
                    .sort(new Document("_id.seq", 1)).into(new ArrayList<>());
        }

        long sequence(String chain, String table) {
            var offset = documents.consumerOffset(chain, SrsConsumerId.of(pipeline(table), sourceAliases.getOrDefault(table, SOURCE)).value());
            return offset == null ? -1 : offset.getList("ringDoneThrough", Document.class, List.of()).stream()
                    .filter(position -> table.equals(position.getString("table")))
                    .mapToLong(position -> position.getLong("sequence")).findFirst().orElse(-1);
        }

        Map<String, Long> confirmed(String chain) { return Map.of(A, sequence(chain, A), B, sequence(chain, B)); }

        void awaitTargets(ControlPlane control, String chain, int id, Map<String, Long> previous) {
            Await.until("both consumers to deliver and ACK the marker " + id, WAIT,
                    () -> TABLES.stream().allMatch(table -> target.getCollection(table).countDocuments(new Document("oid", id)) == 1
                            && sequence(chain, table) > previous.get(table)),
                    () -> confirmed(chain) + " " + TABLES.stream().map(table -> control.failure(pipeline(table))).toList());
            for (String table : TABLES) {
                var expected = source.getCollection(table).find().map(SrsLogJobRecoveryIT::identity).into(new ArrayList<>());
                var actual = target.getCollection(table).find().map(SrsLogJobRecoveryIT::identity).into(new ArrayList<>());
                assertThat(actual).as(table).containsExactlyInAnyOrderElementsOf(expected);
            }
        }

        @Override public void close() {
            try (storage; sourceClient; targetClient; cacheClient; documents) {
                source.drop();
                target.drop();
            }
        }
    }

    private static Document row(int id, String name) { return new Document("_id", id).append("oid", id).append("name", name); }

    private static org.assertj.core.groups.Tuple identity(Document row) {
        return org.assertj.core.groups.Tuple.tuple(((Number) row.get("oid")).longValue(), row.getString("name"));
    }
}
