package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.sun.jdi.ReferenceType;
import com.sun.jdi.StackFrame;
import com.sun.jdi.event.BreakpointEvent;
import com.sun.jdi.event.ClassPrepareEvent;
import com.sun.jdi.request.EventRequest;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.SrsConsumerId;
import io.tapstate.testsupport.DockerGate;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.bson.Document;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Active SRS readers created by v0.9.0 resume on the new capture owner without resetting their data. */
class SrsPublishedCaptureUpgradeIT {
    private static final Duration WAIT = Duration.ofSeconds(75);
    private static final String SOURCE = "upgrade_input";
    private static final String TABLE = "orders";

    private static final String MONGO = "io.tapstate.adapters.mongostore.";
    private static final List<String> CACHE_FACETS = List.of("srs_log_daily", "srs_batch_checkpoints", "srs_replica_control");

    private enum Interruption {
        NONE, CONFIG_TRANSACTION, AFTER_CONFIG, CACHE_TRANSACTION, BEFORE_LOG_JOB
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Interruption.class)
    void publishedSharedCaptureKeepsItsChainAndBothDurableReadersAcrossTheUpgrade(Interruption interruption) throws Exception {
        String binary = System.getProperty("tapstate.e2e.srs-predecessor-jar");
        Assumptions.assumeTrue(binary != null && !binary.isBlank(), "requires a pinned preceding release artifact");
        Path originalJar = Path.of(binary);
        assertThat(originalJar).exists().isRegularFile();
        var digest = MessageDigest.getInstance("SHA-256");
        try (var bytes = new DigestInputStream(Files.newInputStream(originalJar), digest)) {
            bytes.transferTo(OutputStream.nullOutputStream());
        }
        assertThat(HexFormat.of().formatHex(digest.digest())).as("published v0.9.0 server byte identity")
                .isEqualTo("318d876f3ac9af8c285bd676eea520579fbbfa1411dc7560dc833acfab7a8886");
        DockerGate.require();
        RealConnectorGate.require("mongodb");

        String databasePrefix = "srs_upgrade_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        String inputDb = databasePrefix + "_data";
        String input = SharedMongo.replicaSetUrl(inputDb);
        String outputA = SharedMongo.replicaSetUrl(databasePrefix + "_a");
        String outputB = SharedMongo.replicaSetUrl(databasePrefix + "_b");
        Map<String, String> workspace = new LinkedHashMap<>();
        workspace.put(SOURCE + ".tap.yml", """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: "%s", database: %s }
                mode: cdc
                tables: [orders]
                """.formatted(SOURCE, input, inputDb));
        addCopy(workspace, "copy_a", "output_a", outputA);
        addCopy(workspace, "copy_b", "output_b", outputB);

        try (var storage = PreparedNativeStore.create().retainingConnectorDirectory();
                var source = MongoClients.create(input);
                var targetA = MongoClients.create(outputA);
                var targetB = MongoClients.create(outputB);
                var metadata = MongoClients.create(storage.configurationUri());
                var documents = StoreDocuments.nativeSrsAt(storage.cacheUri())) {
            var rows = source.getDatabase(inputDb).getCollection(TABLE);
            var a = targetA.getDatabase(new com.mongodb.ConnectionString(outputA).getDatabase()).getCollection(TABLE);
            var b = targetB.getDatabase(new com.mongodb.ConnectionString(outputB).getDatabase()).getCollection(TABLE);
            rows.insertOne(new Document("_id", 1).append("oid", 1).append("name", "initial"));
            var config = metadata.getDatabase(storage.configurationDatabase());
            var cache = metadata.getDatabase(storage.cacheDatabase());
            removeCandidateBootstrapFacets(config, cache);
            String chain;
            String capture;
            var confirmed = new LinkedHashMap<String, Long>();
            try (var old = RealProcessServer.startPrepared(storage.configurationUri(), originalJar,
                    storage.connectorDirectory(), port -> List.of("--tapstate.cluster.id=" + storage.clusterId(),
                            "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2"))) {
                var control = new ControlPlane(old.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                control.apply(workspace);
                control.discoverSchema(SOURCE, "mongodb", Map.of("uri", input, "database", inputDb));
                control.lifecycle("copy_a", LifecycleVerb.START);
                control.lifecycle("copy_b", LifecycleVerb.START);
                Await.until("both released readers to finish their initial load", WAIT,
                        () -> a.countDocuments() == 1 && b.countDocuments() == 1,
                        () -> control.failure("copy_a") + " " + control.failure("copy_b"));
                rows.insertOne(new Document("_id", 2).append("oid", 2).append("name", "released-marker"));
                Await.until("both target copies to receive the released marker", WAIT,
                        () -> a.countDocuments(new Document("oid", 2)) == 1 && b.countDocuments(new Document("oid", 2)) == 1,
                        () -> control.failure("copy_a") + " " + control.failure("copy_b"));
                assertThat(documents.miningChainIds()).hasSize(1);
                chain = documents.miningChainIds().iterator().next();
                capture = documents.chain(chain).getString("captureId");
                for (String id : List.of("copy_a", "copy_b")) {
                    Await.until("released target ACK for " + id, WAIT,
                            () -> sequence(documents, chain, id) >= 0, () -> id + " consumer has no durable sequence");
                    confirmed.put(id, sequence(documents, chain, id));
                }
            }

            assertPrepared(config, cache, false, false);
            String token = documents.sourceReadOffset(chain);
            assertThat(token).as("last source token from the published binary").isNotBlank();
            var logBefore = documents.chain(chain);
            rows.insertOne(new Document("_id", 3).append("oid", 3).append("name", "between-builds"));
            if (interruption != Interruption.NONE) {
                interruptStartup(storage, interruption);
                assertPrepared(config, cache, interruption != Interruption.CONFIG_TRANSACTION,
                        interruption == Interruption.BEFORE_LOG_JOB);
                assertThat(documents.chain(chain)).containsEntry("captureId", capture)
                        .containsEntry("checkpoint", logBefore.get("checkpoint"));
                assertThat(documents.sourceReadOffset(chain)).isEqualTo(token);
                confirmed.forEach((id, ack) -> assertThat(sequence(documents, chain, id)).isEqualTo(ack));
                assertThat(a.countDocuments(new Document("oid", 3))).isZero();
                assertThat(b.countDocuments(new Document("oid", 3))).isZero();
                rows.insertOne(new Document("_id", 4).append("oid", 4).append("name", "after-crash"));
            }
            int expectedRows = interruption == Interruption.NONE ? 3 : 4;
            try (var current = Tiers.REAL_PROCESS.launch(storage)) {
                var control = new ControlPlane(current.baseUrl());
                storage.loginAndAwaitBusiness(control);
                Await.until("both readers to continue from the released checkpoints", WAIT,
                        () -> a.countDocuments() == expectedRows && b.countDocuments() == expectedRows,
                        () -> control.failure("copy_a") + " " + control.failure("copy_b"));
                for (String id : confirmed.keySet()) {
                    Await.until("replacement to confirm the new event for " + id, WAIT,
                            () -> sequence(documents, chain, id) > confirmed.get(id), () -> control.failure(id).toString());
                    assertThat(control.state(id)).contains(PipelineState.RUNNING);
                }
                assertThat(documents.miningChainIds()).containsExactly(chain);
                assertThat(documents.chain(chain).getString("captureId")).isEqualTo(capture);
                assertPrepared(config, cache, true, true);
                var expected = rows.find().map(SrsPublishedCaptureUpgradeIT::identity).into(new java.util.ArrayList<>());
                assertThat(a.find().map(SrsPublishedCaptureUpgradeIT::identity).into(new java.util.ArrayList<>()))
                        .containsExactlyInAnyOrderElementsOf(expected);
                assertThat(b.find().map(SrsPublishedCaptureUpgradeIT::identity).into(new java.util.ArrayList<>()))
                        .containsExactlyInAnyOrderElementsOf(expected);
            }
        }
    }

    private static org.assertj.core.groups.Tuple identity(Document row) {
        return org.assertj.core.groups.Tuple.tuple(((Number) row.get("oid")).longValue(), row.getString("name"));
    }

    private static void removeCandidateBootstrapFacets(MongoDatabase config, MongoDatabase cache) {
        // PreparedNativeStore provisions with the candidate. Only remove the empty facets absent in v0.9.0.
        for (String collection : CACHE_FACETS) {
            assertThat(cache.getCollection(collection).countDocuments()).isZero();
            cache.getCollection(collection).drop();
        }
        var settings = config.getCollection("srs_replica_settings");
        assertThat(settings.countDocuments()).isZero();
        settings.drop();
        assertThat(config.getCollection("schema_migrations").updateOne(new Document("_id", "config"),
                new Document("$unset", new Document("srsReplicaSettings", ""))).getModifiedCount()).isOne();
    }

    private static void assertPrepared(MongoDatabase config, MongoDatabase cache, boolean configReady, boolean cacheReady) {
        var configVersion = config.getCollection("schema_migrations").find(new Document("_id", "config")).first();
        assertThat(configVersion).isNotNull();
        assertThat(configVersion.get("srsReplicaSettings")).isEqualTo(configReady ? 1 : null);
        assertThat(config.listCollectionNames().into(new java.util.HashSet<>()).contains("srs_replica_settings"))
                .as("CONFIG collection committed with its marker").isEqualTo(configReady);
        for (String facet : CACHE_FACETS) {
            assertThat(cache.listCollectionNames().into(new java.util.HashSet<>()).contains(facet))
                    .as("CACHE facet %s committed", facet).isEqualTo(cacheReady);
        }
    }

    private static void interruptStartup(PreparedNativeStore storage, Interruption interruption) throws Exception {
        try (var process = RealProcessServer.launchingPreparedInJvm(storage.configurationUri(),
                List.of("-Xmx768m", "-XX:ActiveProcessorCount=2",
                        "-agentlib:jdwp=transport=dt_socket,server=y,suspend=y,address=127.0.0.1:0"),
                storage.connectorDirectory(), port -> List.of("--tapstate.cluster.id=" + storage.clusterId(),
                        "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2"))) {
            Await.until("the candidate debugger to listen", WAIT,
                    () -> debuggerListening(process.output()),
                    () -> process.output().toString());
            var vm = process.attachDebugger();
            var requests = vm.eventRequestManager();
            String klass = switch (interruption) {
                case CONFIG_TRANSACTION, CACHE_TRANSACTION -> MONGO + "SystemCollections";
                case AFTER_CONFIG -> MONGO + "MongoCacheDomain";
                case BEFORE_LOG_JOB -> "io.tapstate.runtime.srs.SrsLogJob";
                case NONE -> throw new IllegalArgumentException("no startup boundary");
            };
            // Global method events deoptimize the Boot launcher. Install only the selected breakpoint.
            var prepare = requests.createClassPrepareRequest();
            prepare.addClassFilter(klass);
            prepare.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
            prepare.enable();
            vm.resume();
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (System.nanoTime() < deadline) {
                var events = vm.eventQueue().remove(1000);
                if (events == null) continue;
                for (var event : events) {
                    if (event instanceof ClassPrepareEvent loaded) {
                        var breakpoint = requests.createBreakpointRequest(boundary(interruption, loaded.referenceType()));
                        breakpoint.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
                        breakpoint.enable();
                        prepare.disable();
                    } else if (event instanceof BreakpointEvent hit && atBoundary(interruption, hit)) {
                        System.out.printf("SRS upgrade interruption %s at %s%n", interruption, hit.location());
                        process.kill();
                        return;
                    }
                }
                events.resume();
            }
            throw new AssertionError("startup did not reach " + interruption + " (process log " + process.output() + ")");
        }
    }

    private static boolean debuggerListening(Path output) {
        try {
            return Files.readString(output).contains("Listening for transport dt_socket");
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
    }

    private static com.sun.jdi.Location boundary(Interruption interruption, ReferenceType type) {
        return switch (interruption) {
            case CONFIG_TRANSACTION, CACHE_TRANSACTION -> {
                var method = type.methodsByName("prepareCollectionOn",
                        "(Lcom/mongodb/client/MongoDatabase;Lcom/mongodb/client/ClientSession;)V").getFirst();
                // Stop on the return instruction, after createCollection returns within the transaction.
                yield method.locationOfCodeIndex(method.bytecodes().length - 1L);
            }
            case AFTER_CONFIG -> type.methodsByName("prepareSrsLogManagement").getFirst().location();
            case BEFORE_LOG_JOB -> type.methodsByName("submit").getFirst().location();
            case NONE -> throw new IllegalArgumentException("no startup boundary");
        };
    }

    private static boolean atBoundary(Interruption interruption, BreakpointEvent event) throws Exception {
        return switch (interruption) {
            case CONFIG_TRANSACTION -> event.thread().frames().stream()
                    .anyMatch(frame -> in(frame, "MongoSrsReplicaSettingsStore", "prepare"));
            case CACHE_TRANSACTION -> event.thread().frames().stream()
                    .anyMatch(frame -> in(frame, "MongoCacheMetadataStructure", "prepareSrsLogManagementInTransaction"));
            case AFTER_CONFIG, BEFORE_LOG_JOB -> true;
            case NONE -> false;
        };
    }

    private static boolean in(StackFrame frame, String klass, String method) {
        return frame.location().declaringType().name().equals(MONGO + klass)
                && frame.location().method().name().equals(method);
    }

    private static long sequence(StoreDocuments documents, String chain, String pipeline) {
        var offset = documents.consumerOffset(chain, SrsConsumerId.of(pipeline, SOURCE).value());
        if (offset == null) return -1;
        return offset.getList("ringDoneThrough", Document.class, List.of()).stream()
                .filter(position -> TABLE.equals(position.getString("table")))
                .mapToLong(position -> position.getLong("sequence")).findFirst().orElse(-1);
    }

    private static void addCopy(Map<String, String> workspace, String pipeline, String target, String uri) {
        workspace.put(target + ".tap.yml", """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: "%s" }
                """.formatted(target, uri));
        workspace.put(pipeline + ".tap.yml", """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: [{ id: %s, srs: true }]
                settings: { read_mode: snapshot_and_cdc }
                serve:
                  from: orders
                  sync: [{ source: %s }]
                """.formatted(pipeline, SOURCE, target));
    }
}
