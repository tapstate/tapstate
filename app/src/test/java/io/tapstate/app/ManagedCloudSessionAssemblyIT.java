package io.tapstate.app;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.control.core.CloudAuthenticationService;
import io.tapstate.control.core.CloudCodeExchangeResult;
import io.tapstate.control.core.CloudCodeExchanger;
import io.tapstate.control.core.CloudLoginIdentity;
import io.tapstate.control.core.CloudSessionCallbackVerifier;
import io.tapstate.control.core.CloudSessionService;
import io.tapstate.control.core.ClusterIdentityService;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.StoredArtifact;
import io.tapstate.control.core.TokenSecrets;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.runtime.probe.PipelinePreviewProbe;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.CloudSessionContext;
import io.tapstate.spi.store.CloudSessionIdentity;
import io.tapstate.spi.store.CloudSessionStore;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.net.http.HttpClient;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** Assembly/HTTP/raw-store witness over controlled SDK ports, not real Cloud validation or callback proof. */
@RequiresDocker
class ManagedCloudSessionAssemblyIT {

    private static final String COOKIE = "__Host-tapstate-cloud-session";
    private static final String JTI = "managed-assembly-jti";
    private static final AtomicInteger VALIDATIONS = new AtomicInteger();

    @Container
    private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));

    @TempDir
    Path work;

    @Test
    void theRealAssemblyAuthenticatesOnlyLocalCookiesAttributesResourcesAndReceivesScopedInvalidation() {
        VALIDATIONS.set(0);
        String database = "managed_auth_" + Long.toUnsignedString(System.nanoTime(), 16);
        String uri = MONGO.getReplicaSetUrl(database);
        try (var context = new SpringApplicationBuilder(Assembly.class).run(
                "--server.address=127.0.0.1", "--server.port=0", "--SDK_STATUS_SENDER_ENABLED=false",
                "--tapstate.test.managed-auth=true",
                "--tapstate.cloud.base-url=https://cloud.example", "--tapstate.cloud.token=controlled-machine-token",
                "--tapstate.cloud.atlas-uri=" + uri,
                "--tapstate.cloud.cluster-id=managed-assembly-cluster",
                "--tapstate.store.mongo.operator-state-database=managed_auth_ops_" + Long.toUnsignedString(System.nanoTime(), 16),
                "--tapstate.connectors.plugins-dir=" + work.resolve("plugins"),
                "--tapstate.connectors.seed-dir=" + CloudConnectorTestInputs.seedDirectory())) {
            int port = ((WebServerApplicationContext) context).getWebServer().getPort();
            RestClient client = RestClient.builder().baseUrl("http://127.0.0.1:" + port)
                    .requestFactory(new JdkClientHttpRequestFactory(HttpClient.newBuilder()
                            .followRedirects(HttpClient.Redirect.NEVER).build())).build();
            String header = client.get().uri(builder -> builder.path("/auth/exchange")
                            .queryParam("code", "controlled-code")
                            .queryParam("next", "/pipelines?status=running").build())
                    .exchange((request, response) -> {
                        assertThat(response.getStatusCode().value()).isEqualTo(302);
                        assertThat(response.getHeaders().getFirst(HttpHeaders.LOCATION))
                                .isEqualTo("/pipelines?status=running");
                        return response.getHeaders().getFirst(HttpHeaders.SET_COOKIE);
                    });
            assertThat(header).contains("Max-Age=604800", "Secure", "HttpOnly", "SameSite=Lax")
                    .doesNotContain("controlled-raw-jwt");
            String cookie = header.substring(0, header.indexOf(';'));
            assertThat(cookie).startsWith(COOKIE + "=tcs_");
            String source = """
                    version: tapstate/v1
                    kind: source
                    id: controlled_source
                    connector: mongodb
                    config: { uri: 'mongodb://db.example/target' }
                    """;
            int applied = client.post().uri("/api/artifacts:apply").header(HttpHeaders.COOKIE, cookie)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("drafts", List.of(Map.of("content", source))))
                    .exchange((request, response) -> response.getStatusCode().value());
            assertThat(applied).isEqualTo(200);
            assertThat(client.get().uri("/api/artifacts/controlled_source").header(HttpHeaders.COOKIE, cookie)
                    .retrieve().body(String.class)).contains("user_id: stable-assembly-user");
            assertThat(VALIDATIONS.get()).as("workload requests authenticate locally without another Cloud validation").isEqualTo(1);
            try (var raw = MongoClients.create(uri)) {
                Document stored = SystemCollections.ARTIFACTS.on(raw.getDatabase(database))
                        .find(new Document("_id", "controlled_source")).first();
                assertThat(stored).isNotNull();
                Document metadata = stored.get("body", Document.class).get("metadata", Document.class);
                assertThat(metadata).containsEntry("cloud", true).containsEntry("user_id", "stable-assembly-user");
                Document login = SystemCollections.SESSIONS.on(raw.getDatabase(database))
                        .find(new Document("origin", "cloud")).first();
                assertThat(login).isNotNull().containsEntry("jwtId", JTI).containsEntry("userId", "stable-assembly-user");
                assertThat(login.toJson()).doesNotContain("controlled-raw-jwt", cookie, "controlled-machine-token");
                assertThat(SystemCollections.USERS.on(raw.getDatabase(database)).countDocuments()).isZero();
            }
            int denied = client.post().uri(builder -> builder.path("/auth/invalidate-session")
                            .queryParam("jti", JTI).queryParam("ts", "1780000000000")
                            .queryParam("nonce", "controlled-nonce").queryParam("sign", "invalid").build())
                    .exchange((request, response) -> response.getStatusCode().value());
            assertThat(denied).isEqualTo(401);
            int invalidated = client.post().uri(builder -> builder.path("/auth/invalidate-session")
                            .queryParam("jti", JTI).queryParam("ts", "1780000000000")
                            .queryParam("nonce", "controlled-nonce").queryParam("sign", "controlled").build())
                    .exchange((request, response) -> response.getStatusCode().value());
            assertThat(invalidated).isEqualTo(204);
            int afterRevocation = client.get().uri("/api/artifacts/controlled_source").header(HttpHeaders.COOKIE, cookie)
                    .exchange((request, response) -> response.getStatusCode().value());
            assertThat(afterRevocation).isEqualTo(401);
            assertThat(VALIDATIONS.get()).isEqualTo(1);
        }
    }

    @Test
    void distinctUsersKeepResourceAttributionAndSelectiveRevocationAcrossAContextRestart() {
        String database = "managed_two_users_" + Long.toUnsignedString(System.nanoTime(), 16);
        String uri = MONGO.getReplicaSetUrl(database);
        TwoUserPorts ports = new TwoUserPorts();
        Map<String, String> cookies = new LinkedHashMap<>();
        Map<String, Document> artifacts = new LinkedHashMap<>();
        try (var raw = MongoClients.create(uri)) {
            MongoDatabase stored = raw.getDatabase(database);
            try (var context = startTwoUsers(uri, ports)) {
                RestClient client = client(context);
                for (ControlledLogin login : ports.logins) {
                    String cookie = exchange(client, login);
                    cookies.put(login.jwtId(), cookie);
                    assertCurrentUser(client, cookie, login);
                    apply(client, origin(context), cookie, source(login), pipeline(login));
                    artifacts.put(login.sourceId(), attributed(context, client, stored, cookie,
                            login.sourceId(), login.userId()));
                    artifacts.put(login.pipelineId(), attributed(context, client, stored, cookie,
                            login.pipelineId(), login.userId()));
                }
                String cookieA = cookies.get(ports.userA.jwtId());
                String cookieB = cookies.get(ports.userB.jwtId());
                assertPipelineCatalog(client, cookieA, ports);
                assertPipelineCatalog(client, cookieB, ports);
                SourceResource original = (SourceResource) context.getBean(ArtifactStore.class)
                        .get(ports.userA.sourceId()).orElseThrow();
                // Attribution preserves the creator; it does not introduce a per-user resource ACL.
                apply(client, origin(context), cookieB, """
                        version: tapstate/v1
                        kind: source
                        id: %s
                        connector: mongodb
                        metadata: { description: edited by the second user }
                        """.formatted(ports.userA.sourceId()));
                SourceResource edited = (SourceResource) context.getBean(ArtifactStore.class)
                        .get(ports.userA.sourceId()).orElseThrow();
                assertThat(edited.config()).isEqualTo(original.config());
                assertThat(edited.metadata().description()).isEqualTo("edited by the second user");
                assertThat(CanonicalHash.of(edited)).isNotEqualTo(CanonicalHash.of(original));
                artifacts.put(ports.userA.sourceId(), attributed(context, client, stored, cookieB,
                        ports.userA.sourceId(), ports.userA.userId()));
                assertLoginRows(context, stored, ports, cookies);
                ports.assertOnlyTwoLogins();

                List<Document> beforeBadCallback = loginRows(stored);
                assertThat(callback(client, ports.userA.jwtId(), "invalid")).isEqualTo(401);
                assertThat(loginRows(stored)).isEqualTo(beforeBadCallback);
                assertThat(status(client, cookieA, ports.userA.sourceId())).isEqualTo(200);
                assertThat(status(client, cookieB, ports.userB.sourceId())).isEqualTo(200);

                Document unaffected = loginRow(stored, ports.userB.jwtId());
                assertThat(callback(client, ports.userA.jwtId(), "controlled-two-users")).isEqualTo(204);
                assertThat(callback(client, ports.userA.jwtId(), "controlled-two-users")).isEqualTo(204);
                assertThat(loginRow(stored, ports.userB.jwtId())).isEqualTo(unaffected);
                assertThat(loginRow(stored, ports.userA.jwtId()).getBoolean("revoked")).isTrue();
                assertThat(status(client, cookieA, ports.userA.sourceId())).isEqualTo(401);
                assertThat(status(client, cookieB, ports.userB.sourceId())).isEqualTo(200);
                assertCurrentUserRefused(client, cookieA);
                assertCurrentUser(client, cookieB, ports.userB);
                assertLoginRows(context, stored, ports, cookies);
                ports.assertOnlyTwoLogins();
            }

            try (var restarted = startTwoUsers(uri, ports)) {
                RestClient client = client(restarted);
                String cookieA = cookies.get(ports.userA.jwtId());
                String cookieB = cookies.get(ports.userB.jwtId());
                assertThat(status(client, cookieA, ports.userA.sourceId())).isEqualTo(401);
                assertThat(status(client, cookieB, ports.userB.sourceId())).isEqualTo(200);
                assertCurrentUserRefused(client, cookieA);
                assertCurrentUser(client, cookieB, ports.userB);
                assertPipelineCatalog(client, cookieB, ports);
                for (ControlledLogin login : ports.logins) {
                    for (String id : List.of(login.sourceId(), login.pipelineId())) {
                        assertThat(attributed(restarted, client, stored, cookieB, id, login.userId()))
                                .isEqualTo(artifacts.get(id));
                    }
                }
                assertLoginRows(restarted, stored, ports, cookies);
                ports.assertOnlyTwoLogins();
                client.post().uri("/auth/logout").header(HttpHeaders.COOKIE, cookieB)
                        .header(HttpHeaders.ORIGIN, origin(restarted))
                        .exchange((request, response) -> {
                            assertThat(response.getStatusCode().value()).isEqualTo(204);
                            assertThat(response.getHeaders().getFirst(HttpHeaders.SET_COOKIE))
                                    .contains(COOKIE + "=", "Max-Age=0");
                            return null;
                        });
                assertThat(status(client, cookieB, ports.userB.sourceId())).isEqualTo(401);
                assertThat(status(client, cookieA, ports.userA.sourceId())).isEqualTo(401);
                assertCurrentUserRefused(client, cookieB);
                assertThat(loginRow(stored, ports.userB.jwtId()).getBoolean("revoked")).isTrue();
                assertLoginRows(restarted, stored, ports, cookies);
                ports.assertOnlyTwoLogins();
            }
        }
    }

    @Test
    void distinctVerifiedEmailsStayWithTheirSessionsAcrossAContextRestart() {
        String database = "managed_user_emails_" + Long.toUnsignedString(System.nanoTime(), 16);
        String uri = MONGO.getReplicaSetUrl(database);
        TwoUserPorts ports = new TwoUserPorts();
        Map<String, String> cookies = new LinkedHashMap<>();
        try (var context = startTwoUsers(uri, ports)) {
            RestClient client = client(context);
            for (ControlledLogin login : ports.logins) {
                String cookie = exchange(client, login);
                cookies.put(login.jwtId(), cookie);
                assertCurrentUser(client, cookie, login);
            }
        }
        try (var restarted = startTwoUsers(uri, ports)) {
            RestClient client = client(restarted);
            for (ControlledLogin login : ports.logins) {
                assertCurrentUser(client, cookies.get(login.jwtId()), login);
            }
            assertThat(callback(client, ports.userA.jwtId(), "controlled-two-users")).isEqualTo(204);
            assertCurrentUserRefused(client, cookies.get(ports.userA.jwtId()));
            assertCurrentUser(client, cookies.get(ports.userB.jwtId()), ports.userB);
            ports.assertOnlyTwoLogins();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"dag", "wizard"})
    void draftPublicationPersistsTheVerifiedCreatorThroughHttpAndMongo(String mode) {
        String database = "managed_draft_users_" + Long.toUnsignedString(System.nanoTime(), 16);
        String uri = MONGO.getReplicaSetUrl(database);
        TwoUserPorts ports = new TwoUserPorts();
        try (var raw = MongoClients.create(uri); var context = startTwoUsers(uri, ports)) {
            RestClient client = client(context);
            MongoDatabase stored = raw.getDatabase(database);
            String ownerCookie = exchange(client, ports.userA);
            String editorCookie = exchange(client, ports.userB);
            apply(client, origin(context), ownerCookie, source(ports.userA));
            apply(client, origin(context), editorCookie, source(ports.userB));
            String id = "draft_orders_" + mode;
            Map<String, Object> draft = publicationDraft(id, mode, ports, "Initial draft", null);
            writeDraft(client, origin(context), ownerCookie, id, 0, draft);

            Map<?, ?> preview = client.post().uri("/api/pipelines/" + id + "/draft:preview")
                    .header(HttpHeaders.COOKIE, ownerCookie).header(HttpHeaders.ORIGIN, origin(context))
                    .contentType(MediaType.APPLICATION_JSON).body(Map.of("revision", 1))
                    .retrieve().body(Map.class);
            assertThat(preview).isNotNull();
            assertThat(preview.get("dsl")).isInstanceOf(String.class);
            assertThat((String) preview.get("dsl")).isNotBlank().doesNotContain("user_id:", "cloud: true");
            assertThat(SystemCollections.ARTIFACTS.on(stored).find(new Document("_id", id)).first()).isNull();

            String firstHash = publishDraft(client, origin(context), ownerCookie, id, 1, null);
            attributed(context, client, stored, ownerCookie, id, ports.userA.userId());
            assertPublicationMarkers(stored, id, 1, firstHash, ports.userA.userId());

            Map<String, Object> edit = publicationDraft(id, mode, ports, "Edited by the second user", firstHash);
            writeDraft(client, origin(context), editorCookie, id, 1, edit);
            String editedHash = publishDraft(client, origin(context), editorCookie, id, 2, firstHash);
            assertThat(editedHash).isNotEqualTo(firstHash);
            attributed(context, client, stored, editorCookie, id, ports.userA.userId());
            assertThat(context.getBean(ArtifactStore.class).get(id).orElseThrow().metadata().description())
                    .isEqualTo("Edited by the second user");
            assertPublicationMarkers(stored, id, 2, editedHash, ports.userB.userId());

            assertThat(publishDraft(client, origin(context), ownerCookie, id, 2, editedHash)).isEqualTo(editedHash);
            attributed(context, client, stored, ownerCookie, id, ports.userA.userId());
            assertPublicationMarkers(stored, id, 2, editedHash, ports.userA.userId());
            ports.assertOnlyTwoLogins();
        }
    }

    private static Map<String, Object> publicationDraft(String id, String mode, TwoUserPorts ports,
            String description, String baseHash) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("pipelineId", id);
        body.put("mode", mode);
        body.put("name", id);
        body.put("description", description);
        body.put("baseArtifactHash", baseHash);
        body.put("updatedBy", "untrusted-draft-actor");
        if (mode.equals("dag")) {
            body.put("graph", Map.of("nodes", List.of(
                            Map.of("id", "input", "type", "source", "sourceId", ports.userA.sourceId(),
                                    "table", "orders", "config", Map.of(), "metadata", Map.of()),
                            Map.of("id", "output", "type", "target", "sourceId", ports.userB.sourceId(),
                                    "table", "orders", "config", Map.of("writeMode", "append"), "metadata", Map.of())),
                    "edges", List.of(Map.of("id", "input-output", "source", "input", "target", "output")),
                    "viewport", Map.of("x", 0, "y", 0, "zoom", 1)));
        } else {
            body.put("wizard", Map.of(
                    "root", Map.of("id", "root", "sourceId", ports.userA.sourceId(), "table", "orders",
                            "key", List.of(), "preTransforms", List.of()),
                    "related", List.of(), "transforms", List.of(),
                    "output", Map.of("kind", "source", "config", Map.of(
                            "sourceId", ports.userB.sourceId(), "table", "orders", "writeMode", "append"))));
        }
        return body;
    }

    private static void writeDraft(RestClient client, String origin, String cookie, String id,
            long revision, Map<String, Object> body) {
        var request = client.method(revision == 0 ? HttpMethod.POST : HttpMethod.PUT)
                .uri("/api/pipelines/" + id + "/draft").header(HttpHeaders.COOKIE, cookie)
                .header(HttpHeaders.ORIGIN, origin).contentType(MediaType.APPLICATION_JSON);
        if (revision != 0) request.header(HttpHeaders.IF_MATCH, "\"" + revision + "\"");
        request.body(body).exchange((sent, response) -> {
            assertThat(response.getStatusCode().value()).isEqualTo(revision == 0 ? 201 : 200);
            return null;
        });
    }

    private static String publishDraft(RestClient client, String origin, String cookie, String id,
            long revision, String artifactHash) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("revision", revision);
        body.put("artifactHash", artifactHash);
        Map<?, ?> result = client.post().uri("/api/pipelines/" + id + "/draft:publish")
                .header(HttpHeaders.COOKIE, cookie).header(HttpHeaders.ORIGIN, origin)
                .contentType(MediaType.APPLICATION_JSON).body(body).exchange((sent, response) -> {
                    assertThat(response.getStatusCode().value()).isEqualTo(200);
                    return response.bodyTo(Map.class);
                });
        assertThat(result).isNotNull();
        assertThat(result.get("published")).isEqualTo(true);
        assertThat(result.get("artifactHash")).isInstanceOf(String.class);
        return (String) result.get("artifactHash");
    }

    private static void assertPublicationMarkers(MongoDatabase stored, String id, long revision,
            String hash, String publisher) {
        Document draft = SystemCollections.PIPELINE_DRAFTS.on(stored).find(new Document("_id", id)).first();
        assertThat(draft).isNotNull().containsEntry("baseArtifactHash", hash)
                .containsEntry("publishedArtifactHash", hash).containsEntry("publishedDraftRevision", revision)
                .containsEntry("updatedBy", publisher);
        Document artifact = SystemCollections.ARTIFACTS.on(stored).find(new Document("_id", id)).first();
        assertThat(artifact).isNotNull().containsEntry("contentHash", hash);
    }

    private ConfigurableApplicationContext startTwoUsers(String uri, TwoUserPorts ports) {
        return new SpringApplicationBuilder(TwoUserAssembly.class).environment(CloudFixtureEnvironment.isolated())
                .initializers(context -> context.getBeanFactory().registerSingleton("twoUserPorts", ports))
                .run("--server.address=127.0.0.1", "--server.port=0", "--SDK_STATUS_SENDER_ENABLED=false",
                        "--spring.config.location=optional:classpath:/application.properties",
                        "--tapstate.test.managed-auth-two-users=true",
                        "--tapstate.cloud.base-url=https://cloud.example",
                        "--tapstate.cloud.token=" + TwoUserPorts.STATIC_TOKEN,
                        "--tapstate.cloud.atlas-uri=" + uri,
                        "--tapstate.cloud.cluster-id=" + TwoUserPorts.CLUSTER,
                        "--tapstate.connectors.plugins-dir=" + work.resolve("two-user-plugins"),
                        "--tapstate.connectors.seed-dir=" + CloudConnectorTestInputs.seedDirectory());
    }

    private static String origin(ConfigurableApplicationContext context) {
        return "http://127.0.0.1:" + ((WebServerApplicationContext) context).getWebServer().getPort();
    }

    private static void assertCurrentUser(RestClient client, String cookie, ControlledLogin login) {
        Map<?, ?> body = client.get().uri("/api/auth/me").header(HttpHeaders.COOKIE, cookie)
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode().value()).isEqualTo(200);
                    assertThat(response.getHeaders().getCacheControl()).isEqualTo("no-store");
                    assertThat(response.getHeaders().get(HttpHeaders.SET_COOKIE)).isNull();
                    return response.bodyTo(Map.class);
                });
        assertThat(body.get("mode")).isEqualTo("cloud");
        assertThat(body.get("principal")).isEqualTo(login.userId());
        assertThat(body.get("scopes")).isEqualTo(List.of("read", "write"));
        assertThat(body.get("username")).isNull();
        assertThat(body.get("email")).isEqualTo(login.email());
        assertThat(body.toString()).doesNotContain(cookie, TwoUserPorts.STATIC_TOKEN,
                "jwt", "jti", "password", "displayName");
    }

    private static void assertCurrentUserRefused(RestClient client, String cookie) {
        String body = client.get().uri("/api/auth/me").header(HttpHeaders.COOKIE, cookie)
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode().value()).isEqualTo(401);
                    return response.bodyTo(String.class);
                });
        assertThat(body).contains("TS0210003").doesNotContain(cookie);
    }

    private static void assertPipelineCatalog(RestClient client, String cookie, TwoUserPorts ports) {
        Map<?, ?> body = client.get().uri("/api/pipelines").header(HttpHeaders.COOKIE, cookie)
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode().value()).isEqualTo(200);
                    assertThat(response.getHeaders().get(HttpHeaders.SET_COOKIE)).isNull();
                    return response.bodyTo(Map.class);
                });
        assertThat(body.keySet().stream().map(String::valueOf).toList()).containsExactly("items");
        assertThat(body.get("items")).isInstanceOf(List.class);
        List<?> items = (List<?>) body.get("items");
        assertThat(items).hasSize(2);
        assertThat(items.stream().map(item -> String.valueOf(((Map<?, ?>) item).get("id"))).toList())
                .containsExactlyInAnyOrder(ports.userA.pipelineId(), ports.userB.pipelineId());
        for (Object value : items) {
            Map<?, ?> item = (Map<?, ?>) value;
            assertThat(item.get("name")).isEqualTo(item.get("id"));
            assertThat(item.get("hasArtifact")).isEqualTo(true);
            assertThat(item.get("status")).isInstanceOf(Map.class);
        }
        assertThat(body.toString()).doesNotContain(cookie, TwoUserPorts.STATIC_TOKEN,
                "config", "password", "db.example", "jwt", "jti");
    }

    private static RestClient client(ConfigurableApplicationContext context) {
        var factory = new JdkClientHttpRequestFactory(HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5)).followRedirects(HttpClient.Redirect.NEVER).build());
        factory.setReadTimeout(Duration.ofSeconds(10));
        return RestClient.builder().baseUrl(origin(context)).requestFactory(factory).build();
    }

    private static String exchange(RestClient client, ControlledLogin login) {
        String header = client.get().uri("/auth/exchange?code=" + login.code())
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode().value()).isEqualTo(302);
                    assertThat(response.getHeaders().getFirst(HttpHeaders.LOCATION)).isEqualTo("/");
                    assertThat(response.getHeaders().get(HttpHeaders.SET_COOKIE)).hasSize(1);
                    assertThat(response.bodyTo(String.class)).isNullOrEmpty();
                    return response.getHeaders().getFirst(HttpHeaders.SET_COOKIE);
                });
        assertThat(header).isNotNull().doesNotContain(login.jwt(), login.code(), "Domain=");
        String[] parts = header.split(";\\s*");
        List<String> attributes = Arrays.asList(Arrays.copyOfRange(parts, 1, parts.length));
        assertThat(attributes.stream().filter(attr -> !attr.startsWith("Expires=")).toList())
                .containsExactlyInAnyOrder("Path=/", "Max-Age=604800", "Secure", "HttpOnly", "SameSite=Lax");
        assertThat(attributes.stream().filter(attr -> attr.startsWith("Expires=")).toList())
                .singleElement().asString().endsWith(" GMT");
        assertThat(parts[0]).startsWith(COOKIE + "=tcs_");
        return parts[0];
    }

    private static void apply(RestClient client, String origin, String cookie, String... drafts) {
        client.post().uri("/api/artifacts:apply").header(HttpHeaders.COOKIE, cookie)
                .header(HttpHeaders.ORIGIN, origin).contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("drafts", Arrays.stream(drafts).map(content -> Map.of("content", content)).toList()))
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode().value()).isEqualTo(200);
                    return null;
                });
    }

    private static String source(ControlledLogin login) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: 'mongodb://db.example/target' }
                mode: snapshot
                tables: [orders]
                """.formatted(login.sourceId());
    }

    private static String pipeline(ControlledLogin login) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: %s
                transforms:
                  - id: selected
                    type: filter
                    from: [orders]
                    expr: "true"
                view:
                  id: orders_view
                  from: selected
                  primary_key: id
                  storage:
                    warm:
                      collection: two_user_orders_%s
                """.formatted(login.pipelineId(), login.sourceId(), login.suffix());
    }

    private static Document attributed(ConfigurableApplicationContext context, RestClient client,
            MongoDatabase stored, String cookie, String id, String userId) {
        Resource resource = context.getBean(ArtifactStore.class).get(id).orElseThrow();
        assertThat(resource.metadata().cloud()).isTrue();
        assertThat(resource.metadata().userId()).isEqualTo(userId);
        String hash = CanonicalHash.of(resource);
        Document raw = SystemCollections.ARTIFACTS.on(stored).find(new Document("_id", id)).first();
        assertThat(raw).isNotNull().containsEntry("contentHash", hash);
        Document metadata = raw.get("body", Document.class).get("metadata", Document.class);
        assertThat(metadata).containsEntry("cloud", true).containsEntry("user_id", userId);
        StoredArtifact view = client.get().uri("/api/artifacts/" + id).header(HttpHeaders.COOKIE, cookie)
                .retrieve().body(StoredArtifact.class);
        assertThat(view).isNotNull();
        assertThat(view.id()).isEqualTo(id);
        assertThat(view.kind()).isEqualTo(resource.kind());
        assertThat(view.contentHash()).isEqualTo(hash);
        Resource presented = new DslParser().parse(view.canonicalForm());
        Map<String, Object> expected = new LinkedHashMap<>(new CanonicalWriter().tree(resource));
        Map<String, Object> actual = new LinkedHashMap<>(new CanonicalWriter().tree(presented));
        if (resource instanceof SourceResource) {
            assertThat(view.canonicalForm()).doesNotContain("config:");
            expected.remove("config");
            actual.remove("config");
        }
        assertThat(actual).isEqualTo(expected);
        return raw;
    }

    private static int status(RestClient client, String cookie, String id) {
        return client.get().uri("/api/artifacts/" + id).header(HttpHeaders.COOKIE, cookie)
                .exchange((request, response) -> response.getStatusCode().value());
    }

    private static int callback(RestClient client, String jwtId, String signature) {
        return client.post().uri(builder -> builder.path("/auth/invalidate-session")
                        .queryParam("jti", jwtId).queryParam("ts", "1780000000000")
                        .queryParam("nonce", "two-user-nonce").queryParam("sign", signature).build())
                .exchange((request, response) -> response.getStatusCode().value());
    }

    private static List<Document> loginRows(MongoDatabase stored) {
        return SystemCollections.SESSIONS.on(stored).find(new Document("origin", "cloud"))
                .sort(new Document("jwtId", 1)).into(new ArrayList<>());
    }

    private static Document loginRow(MongoDatabase stored, String jwtId) {
        Document row = SystemCollections.SESSIONS.on(stored)
                .find(new Document("origin", "cloud").append("jwtId", jwtId)).first();
        assertThat(row).isNotNull();
        return row;
    }

    private static void assertLoginRows(ConfigurableApplicationContext context, MongoDatabase stored,
            TwoUserPorts ports, Map<String, String> cookies) {
        assertThat(loginRows(stored)).hasSize(2);
        TokenSecrets secrets = context.getBean(TokenSecrets.class);
        for (ControlledLogin login : ports.logins) {
            Document row = loginRow(stored, login.jwtId());
            assertThat(row).containsEntry("userId", login.userId()).containsEntry("clusterId", TwoUserPorts.CLUSTER);
            assertThat(row.keySet()).containsExactlyInAnyOrder("_id", "origin", "issuer", "organizationId",
                    "clusterId", "jwtId", "secretHash", "userId", "scope", "revoked", "createdAt",
                    "lastUsedAt", "idleExpiresAt", "clusterContext");
            assertThat(row.get("clusterContext", Document.class).getString("userEmail")).isEqualTo(login.email());
            String cookie = cookies.get(login.jwtId());
            String secret = cookie.substring(cookie.lastIndexOf('.') + 1);
            assertThat(row.getString("secretHash")).isEqualTo(secrets.hash(secret));
            for (ControlledLogin other : ports.logins) {
                String otherCookie = cookies.get(other.jwtId());
                assertThat(row.toJson()).doesNotContain(other.jwt(), other.code(), otherCookie,
                        otherCookie.substring(otherCookie.lastIndexOf('.') + 1), TwoUserPorts.STATIC_TOKEN);
            }
        }
        assertThat(SystemCollections.USERS.on(stored).countDocuments()).isZero();
    }

    private record ControlledLogin(String code, String jwt, String userId, String jwtId, String suffix) {
        String email() { return suffix + "@example.test"; }
        String sourceId() { return "two_user_source_" + suffix; }
        String pipelineId() { return "two_user_pipeline_" + suffix; }
    }

    private static final class TwoUserPorts {
        static final String CLUSTER = "managed-two-user-cluster";
        static final String STATIC_TOKEN = "controlled-two-user-machine-token";
        final ControlledLogin userA = new ControlledLogin("two-user-code-a", "controlled-two-user-jwt-a",
                "stable-two-user-a", "two-user-jti-a", "a");
        final ControlledLogin userB = new ControlledLogin("two-user-code-b", "controlled-two-user-jwt-b",
                "stable-two-user-b", "two-user-jti-b", "b");
        final List<ControlledLogin> logins = List.of(userA, userB);
        final AtomicInteger exchanges = new AtomicInteger();
        final AtomicInteger validations = new AtomicInteger();

        void assertOnlyTwoLogins() {
            assertThat(exchanges.get()).isEqualTo(2);
            assertThat(validations.get()).isEqualTo(2);
        }
    }

    static class PreviewProbeAssembly {
        @Bean
        PipelinePreviewProbe pipelinePreviewProbe() {
            return request -> {
                throw new AssertionError("Runtime preview is outside this authentication fixture");
            };
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @ConditionalOnProperty(prefix = "tapstate.test", name = "managed-auth-two-users", havingValue = "true")
    @Import({StoreConfiguration.class, ControlPlaneConfiguration.class, PreviewProbeAssembly.class})
    static class TwoUserAssembly {
        @Bean
        static org.springframework.beans.factory.config.BeanPostProcessor legacyCloudSeedRunner(
                org.springframework.beans.factory.ObjectProvider<io.tapstate.adapters.pdk.ConnectorArtifactRegistrar> registrar,
                org.springframework.beans.factory.ObjectProvider<ConnectorPluginProperties> properties) {
            return CloudConnectorTestInputs.legacySeedRunner(registrar, properties);
        }


        @Bean
        @Primary
        CloudAuthenticationService controlledTwoUserAuthentication(CloudSessionStore sessions,
                TokenSecrets secrets, Clock clock, CloudRuntimeSettings settings, TwoUserPorts ports) {
            CloudSessionIdentity identity = new CloudSessionIdentity(settings.baseUrl().toString(), "controlled-org",
                    settings.clusterId());
            CloudSessionService local = new CloudSessionService(sessions, identity, secrets, clock);
            CloudCodeExchanger exchanger = new CloudCodeExchanger() {
                @Override public String exchange(String code, String cluster) {
                    assertThat(cluster).isEqualTo(TwoUserPorts.CLUSTER);
                    ports.exchanges.incrementAndGet();
                    return ports.logins.stream().filter(login -> login.code().equals(code)).findFirst()
                            .map(ControlledLogin::jwt).orElseThrow(CloudAuthenticationService::unavailable);
                }
                @Override public CloudCodeExchangeResult exchangeWithContext(String code, String cluster) {
                    return new CloudCodeExchangeResult(exchange(code, cluster), new CloudSessionContext(
                            "controlled-org", cluster, "Organization", "Cluster", "region",
                            null, null, "untrusted@example.test"));
                }
            };
            return new CloudAuthenticationService(exchanger, (jwt, expected, audience) -> {
                ports.validations.incrementAndGet();
                if (!identity.equals(expected)) return Optional.empty();
                return ports.logins.stream().filter(login -> login.jwt().equals(jwt)).findFirst()
                        .map(login -> new CloudLoginIdentity(identity, login.userId(), "controlled-org", TwoUserPorts.CLUSTER,
                                login.jwtId(), Scope.WRITE, clock.instant().plusSeconds(900), login.email()));
            }, local);
        }

        @Bean
        @Primary
        CloudSessionCallbackVerifier controlledTwoUserCallbackVerifier(TwoUserPorts ports) {
            return (issuer, org, cluster, method, timestamp, nonce, data, signature) ->
                    issuer.equals("https://cloud.example") && org.equals("controlled-org")
                            && cluster.equals(TwoUserPorts.CLUSTER) && method.equals("POST")
                            && timestamp.equals("1780000000000") && nonce.equals("two-user-nonce")
                            && ports.logins.stream().anyMatch(login -> login.jwtId().equals(data))
                            && signature.equals("controlled-two-users");
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @ConditionalOnProperty(prefix = "tapstate.test", name = "managed-auth", havingValue = "true")
    @Import({StoreConfiguration.class, ControlPlaneConfiguration.class, PreviewProbeAssembly.class})
    static class Assembly {
        @Bean
        static org.springframework.beans.factory.config.BeanPostProcessor legacyCloudSeedRunner(
                org.springframework.beans.factory.ObjectProvider<io.tapstate.adapters.pdk.ConnectorArtifactRegistrar> registrar,
                org.springframework.beans.factory.ObjectProvider<ConnectorPluginProperties> properties) {
            return CloudConnectorTestInputs.legacySeedRunner(registrar, properties);
        }


        @Bean
        @Primary
        CloudAuthenticationService controlledAuthentication(
                CloudSessionStore sessions, TokenSecrets secrets, Clock clock, ClusterIdentityService clusters) {
            CloudSessionIdentity identity = new CloudSessionIdentity("https://cloud.example", "controlled-org",
                    clusters.identityView().clusterId());
            CloudSessionService local = new CloudSessionService(sessions, identity, secrets, clock);
            return new CloudAuthenticationService((code, cluster) -> "controlled-raw-jwt", (jwt, expected, audience) -> {
                VALIDATIONS.incrementAndGet();
                return Optional.of(new CloudLoginIdentity(identity, "stable-assembly-user", JTI,
                        Scope.WRITE, clock.instant().plusSeconds(900)));
            }, local);
        }

        @Bean
        @Primary
        CloudSessionCallbackVerifier controlledCallbackVerifier() {
            return (issuer, org, cluster, method, timestamp, nonce, data, signature) ->
                    method.equals("POST") && timestamp.equals("1780000000000")
                            && nonce.equals("controlled-nonce") && data.equals(JTI)
                            && signature.equals("controlled");
        }
    }
}
