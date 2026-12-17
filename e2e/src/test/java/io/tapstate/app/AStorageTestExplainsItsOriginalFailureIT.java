package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.mongodb.client.MongoClients;
import io.tapstate.control.core.StorageSetupService;
import io.tapstate.testsupport.ContainerLabels;
import io.tapstate.testsupport.RequiresDocker;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.web.client.RestClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.DockerImageName;

/** Authenticated management, database roles and log correlation require the live Java boundary. */
@RequiresDocker
class AStorageTestExplainsItsOriginalFailureIT {
    private static final String PASSWORD = "storage-evidence-password-sentinel";
    private static final String REJECTED = "rejected-password-sentinel";
    private static final String DATABASE = "diagnostic_cache";
    @TempDir Path work;

    @Test void authenticationAndPermissionsHaveDifferentEvidenceForTheSameSetup() throws Exception {
        byte[] key = new byte[64];
        new java.security.SecureRandom().nextBytes(key);
        try (var mongo = new GenericContainer<>(DockerImageName.parse("mongo:7.0"))
                .withExposedPorts(27017).withEnv("MONGO_INITDB_ROOT_USERNAME", "root")
                .withEnv("MONGO_INITDB_ROOT_PASSWORD", PASSWORD)
                .withCopyToContainer(Transferable.of(Base64.getEncoder().encode(key), 0400), "/data/configdb/member.key")
                .withCommand("--replSet", "diagnostic-rs", "--keyFile", "/data/configdb/member.key", "--bind_ip_all",
                        "--setParameter", "enableTestCommands=1")
                .waitingFor(new WaitAllStrategy().withStrategy(Wait.forLogMessage(".*MongoDB init process complete; ready for start up.*", 1))
                        .withStrategy(Wait.forLogMessage("(?i).*waiting for connections.*", 2)).withStrategy(Wait.forListeningPort()))
                .withStartupTimeout(Duration.ofSeconds(90))) {
            ContainerLabels.configure(mongo);
            mongo.start();
            var initialized = mongo.execInContainer("mongosh", "--quiet", "--username", "root", "--password", PASSWORD,
                    "--authenticationDatabase", "admin", "--eval", "rs.initiate({_id:'diagnostic-rs',members:[{_id:0,host:'localhost:27017'}]})");
            assertThat(initialized.getExitCode()).isZero();
            try (var admin = MongoClients.create(uri(mongo, "root", PASSWORD, "admin"))) {
                io.tapstate.e2e.Await.until("authenticated Mongo primary", Duration.ofSeconds(30),
                        () -> Boolean.TRUE.equals(admin.getDatabase("admin").runCommand(new Document("hello", 1)).getBoolean("isWritablePrimary")),
                        () -> "primary election pending");
                for (String user : List.of("writer", "denied"))
                    admin.getDatabase("admin").runCommand(new Document("createUser", user).append("pwd", PASSWORD).append("roles",
                            user.equals("writer") ? List.of(new Document("role", "readWrite").append("db", DATABASE)) : List.of()));
                admin.getDatabase(DATABASE).runCommand(new Document("createRole", "without_indexes").append("roles", List.of())
                        .append("privileges", List.of(new Document("resource", new Document("db", DATABASE).append("collection", ""))
                                .append("actions", List.of("find", "insert", "update", "remove", "createCollection", "listCollections")))));
                admin.getDatabase("admin").runCommand(new Document("createUser", "noindex").append("pwd", PASSWORD)
                        .append("roles", List.of(new Document("role", "without_indexes").append("db", DATABASE))));
                var files = InstallationFiles.initialize(work.resolve("installation"));
                var setup = InstallationCommand.authorize(files, new MongoProperties(), Clock.systemUTC());
                try (var context = new SpringApplicationBuilder(Bootstrap.class).run(
                        "--spring.config.location=optional:classpath:/application.properties",
                        "--spring.main.web-application-type=servlet",
                        "--tapstate.installation.require-credential=true", "--tapstate.installation.directory=" + files.directory(),
                        "--tapstate.control.auth.jwt-secret=storage-evidence-e2e-signing-key",
                        "--tapstate.connectors.plugins-dir=" + work.resolve("plugins"),
                        "--tapstate.connectors.seed-dir=" + work.resolve("seeds"),
                        "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2",
                        "--server.address=127.0.0.1", "--server.port=0", "--logging.level.root=ERROR")) {
                    String management = files.stage().managementUrl();
                    assertThat(management).startsWith("http://127.0.0.1:");
                    var client = RestClient.builder().baseUrl(management).defaultHeader("Origin", management)
                            .defaultHeader(OnPremInstallation.CAPABILITY_HEADER, setup.token()).build();
                    Logger logger = (Logger) LoggerFactory.getLogger(StorageSetupService.class);
                    var previous = logger.getLevel();
                    var events = new ListAppender<ILoggingEvent>();
                    events.start(); logger.setLevel(ch.qos.logback.classic.Level.WARN); logger.addAppender(events);
                    try {
                        for (String failure : List.of("authentication", "permissions", "indexes")) {
                            events.list.clear();
                            String rejectedUri = uri(mongo, failure.equals("authentication") ? "writer" : failure.equals("permissions") ? "denied" : "noindex",
                                    failure.equals("authentication") ? REJECTED : PASSWORD, DATABASE);
                            var request = Map.of("operationId", setup.scope().operationId(), "generation", setup.scope().generation(),
                                    "candidate", candidate(mongo, rejectedUri), "layer", "CACHE");
                            var response = client.post().uri("/api/storage/test").body(request).exchange((sent, answer) -> {
                                var body = answer.bodyTo(Map.class);
                                assertThat(answer.getStatusCode().value()).as(String.valueOf(body)).isEqualTo(400);
                                return body;
                            });
                            String expectedCause = failure.equals("authentication") ? "TS0480003"
                                    : failure.equals("permissions") ? "TS0470003" : "TS0470002";
                            assertThat(response).containsEntry("code", "TS0210026");
                            assertThat((Map<String, Object>) response.get("params")).containsEntry("layer", "CACHE").containsEntry("causeCode", expectedCause);
                            assertThat(events.list).singleElement().satisfies(event -> {
                                assertThat(event.getFormattedMessage()).contains("operationId=" + setup.scope().operationId(),
                                        "generation=" + setup.scope().generation(), "layer=CACHE", "causeCode=" + expectedCause,
                                        failure.equals("authentication") ? "step=CONNECT"
                                                : failure.equals("permissions") ? "step=LIST_COLLECTIONS" : "step=TRANSACTIONAL_PERMISSIONS",
                                        failure.equals("authentication") ? "cause_code=18" : "driver_code=13",
                                        failure.equals("authentication") ? "driver_type=SECURITY" : "driver_type=COMMAND")
                                        .doesNotContain(PASSWORD, REJECTED, "mongodb://", "writer", "denied", "noindex");
                                assertThat(event.getThrowableProxy()).isNull();
                            });
                            assertThat(response.toString()).doesNotContain(PASSWORD, REJECTED, "mongodb://");
                            assertThat(admin.getDatabase(DATABASE).listCollectionNames().into(new java.util.ArrayList<>())).isEmpty();
                        }
                        events.list.clear();
                        var adminDatabase = admin.getDatabase("admin");
                        adminDatabase.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "alwaysOn")
                                .append("data", new Document("failCommands", List.of("abortTransaction")).append("errorCode", 2)));
                        try {
                            var inconclusive = client.post().uri("/api/storage/test").body(Map.of(
                                    "operationId", setup.scope().operationId(), "generation", setup.scope().generation(),
                                    "candidate", candidate(mongo, uri(mongo, "noindex", PASSWORD, DATABASE)),
                                    "layer", "CACHE", "acceptCacheProfile", true)).retrieve().body(Map.class);
                            assertThat(inconclusive).doesNotContainKeys("testStamp", "expiresAt");
                            assertThat((Map<String, Object>) inconclusive.get("cacheProfile"))
                                    .containsEntry("status", "ROLLBACK_UNCONFIRMED").containsKey("rollback");
                            assertThat(events.list).singleElement().satisfies(event -> {
                                assertThat(event.getFormattedMessage()).contains("operationId=" + setup.scope().operationId(),
                                        "causeCode=TS0470002", "step=TRANSACTIONAL_PERMISSIONS", "driver_code=13")
                                        .doesNotContain(PASSWORD, "mongodb://");
                                assertThat(event.getThrowableProxy()).isNull();
                            });
                        } finally {
                            adminDatabase.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                        }
                        var passed = client.post().uri("/api/storage/test").body(Map.of("operationId", setup.scope().operationId(),
                                "generation", setup.scope().generation(), "candidate", candidate(mongo, uri(mongo, "writer", PASSWORD, DATABASE)),
                                "layer", "CACHE", "acceptCacheProfile", true))
                                .retrieve().body(Map.class);
                        assertThat(passed).containsKey("testStamp");
                        var profile = (Map<String, Object>) passed.get("cacheProfile");
                        assertThat(profile.get("status")).isIn("PASSED", "SLOW");
                        assertThat((Map<String, Object>) profile.get("ping")).containsEntry("samples", 5).containsKey("p50Ms");
                        assertThat((Map<String, Object>) profile.get("write")).containsEntry("bsonBytes", 1024)
                                .containsEntry("documentCount", 1).containsEntry("sample", "SYNTHETIC_BSON");
                        assertThat(admin.getDatabase(DATABASE).listCollectionNames().into(new java.util.ArrayList<>())).isEmpty();
                        assertThat(files.configurationUri()).isEmpty();
                    } finally { logger.detachAppender(events); events.stop(); logger.setLevel(previous); }
                }
            }
        }
    }

    private static Map<String, Object> candidate(GenericContainer<?> mongo, String cache) {
        return Map.of("configuration", connection(uri(mongo, "writer", PASSWORD, "config_test"), "config_test"),
                "cache", connection(cache, DATABASE), "master", connection(uri(mongo, "writer", PASSWORD, "views_test"), "views_test"));
    }
    private static Map<String, String> connection(String uri, String database) {
        return Map.of("kind", "MONGODB", "uri", uri, "database", database);
    }
    private static String uri(GenericContainer<?> mongo, String user, String password, String database) {
        return "mongodb://" + user + ":" + password + "@" + mongo.getHost() + ":" + mongo.getMappedPort(27017)
                + "/" + database + "?replicaSet=diagnostic-rs&directConnection=true&authSource=admin";
    }
}
