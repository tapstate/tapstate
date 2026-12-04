package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoClients;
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
import org.bson.Document;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

/** Active SRS readers created by v0.9.0 resume on the new capture owner without resetting their data. */
class SrsPublishedCaptureUpgradeIT {
    private static final Duration WAIT = Duration.ofSeconds(75);
    private static final String SOURCE = "upgrade_input";
    private static final String TABLE = "orders";

    @Test
    void publishedSharedCaptureKeepsItsChainAndBothDurableReadersAcrossTheUpgrade() throws Exception {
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

        String inputDb = "srs_predecessor_09_data";
        String input = SharedMongo.replicaSetUrl(inputDb);
        String outputA = SharedMongo.replicaSetUrl("srs_predecessor_09_a");
        String outputB = SharedMongo.replicaSetUrl("srs_predecessor_09_b");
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
                var documents = StoreDocuments.nativeSrsAt(storage.cacheUri())) {
            var rows = source.getDatabase(inputDb).getCollection(TABLE);
            var a = targetA.getDatabase(new com.mongodb.ConnectionString(outputA).getDatabase()).getCollection(TABLE);
            var b = targetB.getDatabase(new com.mongodb.ConnectionString(outputB).getDatabase()).getCollection(TABLE);
            rows.drop();
            a.drop();
            b.drop();
            rows.insertOne(new Document("_id", 1).append("oid", 1).append("name", "initial"));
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

            rows.insertOne(new Document("_id", 3).append("oid", 3).append("name", "between-builds"));
            try (var current = Tiers.REAL_PROCESS.launch(storage)) {
                var control = new ControlPlane(current.baseUrl());
                storage.loginAndAwaitBusiness(control);
                Await.until("both readers to continue from the released checkpoints", WAIT,
                        () -> a.countDocuments(new Document("oid", 3)) == 1 && b.countDocuments(new Document("oid", 3)) == 1,
                        () -> control.failure("copy_a") + " " + control.failure("copy_b"));
                for (String id : confirmed.keySet()) {
                    Await.until("replacement to confirm the new event for " + id, WAIT,
                            () -> sequence(documents, chain, id) > confirmed.get(id), () -> control.failure(id).toString());
                    assertThat(control.state(id)).contains(PipelineState.RUNNING);
                }
                assertThat(documents.miningChainIds()).containsExactly(chain);
                assertThat(documents.chain(chain).getString("captureId")).isEqualTo(capture);
                assertThat(a.countDocuments()).isEqualTo(3);
                assertThat(b.countDocuments()).isEqualTo(3);
            }
        }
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
