package io.tapstate.e2e;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.testsupport.DockerGate;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/** A real maintenance command advances CONFIG beyond the older published binary's ceiling. */
class OldBinaryRefusesNewStoreIT {
    private static final String USER = "rollback-admin";
    private static final String PASSWORD = "rollback-local-password";
    private static final String SOURCE = "encrypted_rollback_source";
    private static final String SENTINEL = "rollback-config-plaintext-sentinel";
    private static final Duration READY = Duration.ofSeconds(90);

    @BeforeAll
    static void requireTheUpgradeLane() {
        UpgradeLaneGate.require();
        DockerGate.require();
    }

    @Test
    void aBinaryFromTheReleaseLineWillNotOpenAStoreThisBuildHasMigrated() throws Exception {
        var jar = RealProcessServer.bootJar();
        try (var mongo = NetworkedMongo.start();
                var installation = new NativeUpgradeInstallation(mongo, NativeUpgradeInstallation.OP_08);
                var client = MongoClients.create(mongo.uriForThisHost(NativeUpgradeInstallation.CONFIG))) {
            var config = client.getDatabase(NativeUpgradeInstallation.CONFIG);
            ControlPlane.StoredArtifact original;
            try (var old = installation.install(null, null, USER, PASSWORD)) {
                var control = loginWhenAvailable(old);
                control.apply(Map.of("encrypted.tap.yml", """
                        version: tapstate/v1
                        kind: source
                        id: %s
                        connector: mongodb
                        config:
                          uri: mongodb://fake-user:fake-password@localhost/data
                          nested: { unmarkedValue: %s }
                        """.formatted(SOURCE, SENTINEL)));
                original = control.artifact(SOURCE).orElseThrow();
                old.stopGracefully();
            }

            var oldVersion = UpgradeStoreImage.configVersion(config).getInteger("installedVersion");
            assertThat(oldVersion).as("schema produced by the real 0.8.0 installation").isEqualTo(3);
            var encrypted = SystemCollections.SOURCES.on(config).find(new Document("_id", SOURCE)).first();
            assertThat(encrypted).isNotNull();
            assertThat(encrypted.get("body", Document.class).get("config"))
                    .isInstanceOf(String.class).asString().startsWith("tscfg:");
            assertThat(encrypted.toJson()).doesNotContain(SENTINEL, "fake-password");
            installation.backup();

            installation.enableFirstClearingStop(jar);
            assertThat(UpgradeStoreImage.configVersion(config))
                    .containsEntry("installedVersion", 4).containsEntry("componentVersion", oldVersion);
            String credential;
            try (var candidate = installation.start(null, jar)) {
                var admitted = loginWhenAvailable(candidate);
                assertThat(admitted.artifact(SOURCE)).contains(original);
                credential = admitted.credential();
                candidate.stopGracefully();
            }

            var beforeRefusal = snapshot(client);
            var keyring = SystemCollections.CLUSTER_KEYS.on(config)
                    .find(new Document("_id", "cluster")).first();
            assertThat(keyring).isNotNull();
            String keyMaterial = keyring.getString("material");
            assertThat(keyMaterial).isNotBlank();
            installation.requireOldVersionRefusal(SENTINEL, "fake-password", PASSWORD, keyMaterial);
            try (var refused = installation.start(null, null)) {
                refused.awaitStorageEntry("UNAVAILABLE");
                try (var auth = HttpClient.newHttpClient()) {
                    var login = auth.send(HttpRequest.newBuilder(refused.baseUrl().resolve("/auth/login"))
                            .timeout(Duration.ofSeconds(10)).header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(
                                    new Document("username", USER).append("password", PASSWORD).toJson()))
                            .build(), HttpResponse.BodyHandlers.ofString());
                    assertThat(login.statusCode()).isEqualTo(503);
                    var protectedRead = auth.send(HttpRequest.newBuilder(
                                    refused.baseUrl().resolve("/api/artifacts/" + SOURCE))
                            .timeout(Duration.ofSeconds(10)).header("Authorization", "Bearer " + credential).GET()
                            .build(), HttpResponse.BodyHandlers.ofString());
                    assertThat(protectedRead.statusCode()).isEqualTo(503);
                }
                refused.stopGracefully();
            }
            assertThat(snapshot(client)).as("old binary leaves the migrated stores intact").isEqualTo(beforeRefusal);
            assertThat(SystemCollections.SOURCES.on(config).find(new Document("_id", SOURCE)).first())
                    .as("the encrypted Source bytes survive migration and refused rollback").isEqualTo(encrypted);

            installation.restore();
            assertThat(UpgradeStoreImage.configVersion(config).getInteger("installedVersion")).isEqualTo(oldVersion);
            try (var restored = installation.start(null, null)) {
                assertThat(loginWhenAvailable(restored).artifact(SOURCE)).contains(original);
                restored.stopGracefully();
            }
        }
    }

    private static ControlPlane loginWhenAvailable(PublishedImageServer server) {
        server.awaitStorageEntry("LOGIN");
        var control = new ControlPlane(server.baseUrl());
        control.login(USER, PASSWORD);
        Await.answered("the authenticated artifact API to become available", READY,
                () -> control.artifactIdsIfConfigurationAvailable(Duration.ofSeconds(5), "control.storage-unavailable"));
        return control;
    }

    private static Map<String, Map<String, Object>> snapshot(MongoClient client) {
        var stores = new TreeMap<String, Map<String, Object>>();
        for (String database : NativeUpgradeInstallation.DATABASES) {
            stores.put(database, UpgradeStoreImage.snapshot(client.getDatabase(database)));
        }
        return stores;
    }
}
