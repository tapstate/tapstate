package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import com.sun.net.httpserver.HttpServer;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.CloudReadCommandProbe;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.spi.store.ClusterExecutionProfile;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimStore;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import io.tapstate.testsupport.MongoRenewedTopology;
import io.tapstate.testsupport.RequiresDocker;
import java.net.ProxySelector;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.web.filter.OncePerRequestFilter;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@RequiresDocker
class ClusterProjectionReadBudgetIT {
    private static final String USER = "projection-admin";
    private static final String PASSWORD = "isolated-projection-password";
    private static final String ENDPOINT = "/api/cluster/members";
    private static final Instant BACKOFF = Instant.parse("2099-01-01T00:00:00Z");
    @TempDir Path work;

    @Test void twoAuthenticatedMembersReadTheSameScopedQueueInBatches() throws Exception {
        try (var mongo = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
                .withTmpFs(Map.of("/data/db", "rw", "/data/configdb", "rw"))
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withMemory(768L * 1024 * 1024).withNanoCPUs(1_000_000_000L))
                .withCommand("--replSet", "docker-rs", "--bind_ip_all", "--wiredTigerCacheSizeGB", "0.25")) {
            io.tapstate.testsupport.ContainerLabels.configure(mongo);
            mongo.start();
            var storage = NativeAppStorage.createOnPremWithAdmin(mongo, "cluster_projection_budget", USER, PASSWORD);
            var topology = new MongoRenewedTopology(storage.clusterId());
            var probe = new AtomicReference<CompletableFuture<CloudReadCommandProbe.Observation>>();
            try (var observer = MongoClients.create(storage.configurationUri());
                    var http = HttpClient.newBuilder().proxy(ProxySelector.of(null)).build();
                    var original = start(storage, topology, MongoRenewedTopology.ORIGINAL, 0, probe)) {
                var engine = NativeAppStorage.business(original).getBean(HazelcastInstance.class);
                int seed = engine.getCluster().getLocalMember().getAddress().getPort();
                try (var peer = start(storage, topology, MongoRenewedTopology.PEER, seed, probe)) {
                    NativeAppStorage.awaitBusiness(original);
                    NativeAppStorage.awaitBusiness(peer);
                    var first = NativeAppStorage.advertisedControl(original);
                    var second = NativeAppStorage.advertisedControl(peer);
                    var token = postToken(http, first, "/auth/login", null, Map.of("username", USER, "password", PASSWORD), 200);
                    assertThat(get(http, first, null, false).statusCode()).isEqualTo(401);
                    await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                            assertThat(read(http, first, token, probe).body().get("observation"))
                                    .asInstanceOf(org.assertj.core.api.InstanceOfAssertFactories.MAP)
                                    .containsEntry("qualified", true));

                    var configuration = observer.getDatabase(storage.configurationDatabase());
                    var cache = observer.getDatabase(storage.cacheDatabase());
                    retainDepartedIdentity(cache, storage.clusterId());
                    rejectIncompatible(original, storage.clusterId(), "rejected-first");
                    rejectIncompatible(original, storage.clusterId(), "rejected-latest");
                    seed(storage, configuration, cache, 0, 1, true);
                    var small = read(http, first, token, probe);
                    assertThat(pipelines(small.body())).hasSize(1);
                    assertQueueCommands(small, 1, 0, 1);

                    seed(storage, configuration, cache, 1, 69, true);
                    var full = read(http, first, token, probe);
                    assertThat(pipelines(full.body())).hasSize(70);
                    assertQueueCommands(full, 1, 1, 70);

                    seed(storage, configuration, cache, 1000, 256, false);
                    var grown = read(http, first, token, probe);
                    assertThat(pipelines(grown.body())).isEqualTo(pipelines(full.body()));
                    assertQueueCommands(grown, 1, 1, 70);
                    assertThat(grown.commands().collectionCommands()).isEqualTo(full.commands().collectionCommands());

                    var queue = pipelines(grown.body());
                    assertThat(object(queue.getFirst().get("recovery"))).containsEntry("status", "RETRY_BACKOFF")
                            .containsEntry("attempt", 2L).containsEntry("oldExecutionGeneration", 40L)
                            .containsEntry("queuePosition", 1L).containsEntry("retryEligibleAt", BACKOFF.toString());
                    assertThat(object(object(queue.getFirst().get("recovery")).get("reason")))
                            .containsEntry("kind", "CAPACITY_REFUSED").containsEntry("code", "TS0370002")
                            .containsEntry("params", Map.of("dimension", "processors"));
                    assertThat(object(queue.get(1).get("recovery"))).containsEntry("status", "WAITING_PERMIT")
                            .containsEntry("cause", "FULL_CLUSTER_RESTART").containsEntry("queuePosition", 2L);
                    var failed = object(queue.get(2).get("recovery"));
                    assertThat(failed).containsEntry("status", "REBUILD_FAILED").containsEntry("newExecutionGeneration", 41L);
                    assertThat(failed.get("queuePosition")).isNull();
                    assertThat(object(failed.get("reason"))).containsEntry("code", "TS0280004")
                            .containsEntry("params", Map.of("pipeline", "case-0002"));
                    assertThat(object(queue.get(3).get("recovery"))).containsEntry("phase", "OUTCOME_UNKNOWN")
                            .containsEntry("newExecutionGeneration", 41L);
                    assertThat(object(grown.body().get("recovery"))).isEqualTo(Map.of(
                            "status", "RECOVERING", "cause", "FULL_CLUSTER_RESTART"));
                    assertThat(object(grown.body().get("lastProfileRejection"))).containsEntry("state", "INCOMPATIBLE")
                            .containsEntry("nodeId", "rejected-latest");
                    assertThat(object(grown.body().get("observation"))).containsEntry("source", "QUALIFIED_NATIVE_VIEW");
                    assertThat(grown.body()).containsEntry("profileGeneration", 1L);
                    var members = ((List<?>) grown.body().get("members")).stream().map(ClusterProjectionReadBudgetIT::object).toList();
                    assertThat(members).hasSize(3);
                    var departed = members.stream().filter(member -> "departed-fixture".equals(member.get("nodeId"))).findFirst().orElseThrow();
                    assertThat(departed).containsEntry("state", "LOST").containsEntry("sessionLeased", true)
                            .containsEntry("controlUrl", "http://127.0.0.1:1111").containsEntry("source", "CACHE_NODE_REGISTRY");
                    assertThat(Instant.parse((String) departed.get("heartbeatDeadline"))).isAfter(Instant.now());

                    // The two reads can straddle a lease renewal or native sampling tick. Compare
                    // everything at the same sample and retry only while those clock facts advance.
                    await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                        var a = read(http, first, token, probe).body();
                        var b = read(http, second, token, probe).body();
                        assertThat(b).isEqualTo(a);
                    });
                    var machine = postToken(http, first, "/api/tokens", token, Map.of("scope", "READ"), 201);
                    var compared = compareCliToPeer(http, second, machine);
                    var rest = read(http, first, token, probe).body();
                    assertThat(clockIndependent(compared)).isEqualTo(clockIndependent(rest));
                    System.out.println("CLUSTER_PROJECTION_VERSIONS REST=" + rest.get("observation") + " CLI=" + compared.get("observation"));
                }
            }
        }
    }

    private static void rejectIncompatible(ConfigurableApplicationContext app, String cluster, String node) {
        var claims = NativeAppStorage.business(app).getBean(WorkloadClaimStore.class);
        assertThat(claims.acquireClusterNode(new WorkloadClaimKey(cluster, WorkloadClaimType.NODE_SESSION, node),
                new WorkloadOwner(node, node + "-boot"), new ClusterExecutionProfile(Map.of("test", "different")),
                Duration.ofMinutes(1))).isEmpty();
    }

    /** Fixed last-joined/lease facts for a member absent from both real Hazelcast live views. */
    private static void retainDepartedIdentity(MongoDatabase cache, String cluster) {
        String departed = "departed-fixture";
        String boot = "departed-boot";
        var registry = SystemCollections.CACHE_CLUSTER_NODE_REGISTRY.on(cache);
        var source = new Document("_id", new Document("nodeId", MongoRenewedTopology.PEER));
        var row = registry.find(source).first();
        var id = new Document("nodeId", departed);
        registry.insertOne(row.append("_id", id).append("bootId", boot)
                .append("controlUrl", "http://127.0.0.1:1111")
                .append("nativeMember", new Document("node", departed).append("boot", boot)
                        .append("uuid", "departed-uuid").append("address", "[127.0.0.1]:1112")));
        registry.updateOne(new Document("_id", cluster), new Document("$inc", new Document("rowCount", 1L)));

        var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(cache);
        var peerKey = new Document("clusterId", cluster).append("resourceType", "NODE_SESSION")
                .append("resourceId", MongoRenewedTopology.PEER);
        var lease = claims.find(new Document("_id", peerKey)).first();
        claims.insertOne(lease.append("_id", new Document(peerKey).append("resourceId", departed))
                .append("resourceId", departed).append("ownerNodeId", departed).append("ownerBootId", boot)
                .append("leaseUntil", Date.from(BACKOFF)));
    }

    private static void seed(NativeAppStorage storage, MongoDatabase config, MongoDatabase cache, int first, int count, boolean returned) {
        var business = storage.preparation().businessScope();
        var intents = new ArrayList<Document>();
        var queue = new ArrayList<Document>();
        for (int index = first; index < first + count; index++) {
            String pipeline = String.format(java.util.Locale.ROOT, "case-%04d", index);
            var scope = new Document("clusterId", business.clusterId()).append("bindingVersion", business.bindingVersion())
                    .append("cacheIncarnation", business.cacheIncarnation()).append("pipelineId", pipeline)
                    .append("stateGeneration", 1L);
            if (returned) intents.add(new Document(scope).append("_id", pipeline).append("intentRevision", 1L)
                    .append("targetState", "STOPPED").append("deleted", false));
            var row = new Document("_id", scope).append("scope", scope).append("profileGeneration", 1L)
                    .append("enqueueSequence", index + 1L).append("originalExecution", 40L).append("intentRevision", 1L)
                    .append("cause", index == 0 ? "MEMBER_LOSS" : "FULL_CLUSTER_RESTART")
                    .append("state", index == 0 ? "RETRY_BACKOFF" : "WAITING_PERMIT")
                    .append("attempts", index == 0 ? 2 : 0).append("eligibleAt", Date.from(BACKOFF));
            if (index == 0) row.append("reason", "processors");
            if (index == 2) row.append("state", "REBUILD_FAILED").append("successor", 41L).append("attempts", 1)
                    .append("reason", "TS0280004").append("reasonParams", new Document("pipeline", pipeline));
            if (index == 3) row.append("state", "OUTCOME_UNKNOWN").append("successor", 41L).append("attempts", 1)
                    .append("reason", "startup-outcome-unknown");
            queue.add(row);
        }
        SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE.on(cache).insertMany(queue);
        if (!intents.isEmpty()) SystemCollections.PIPELINE_INTENTS.on(config).insertMany(intents);
    }

    private static void assertQueueCommands(Read read, int finds, int continuations, int rows) {
        var commands = read.commands();
        assertThat(commands.collectionCommands().getOrDefault("find:cluster_recovery_queue", 0)).isEqualTo(finds);
        assertThat(commands.collectionCommands().getOrDefault("getMore:cluster_recovery_queue", 0)).isEqualTo(continuations);
        assertThat(commands.cursorBatches().get("cluster_recovery_queue")).hasSize(finds + continuations)
                .allMatch(count -> count <= 64);
        assertThat(commands.cursorBatches().get("cluster_recovery_queue").stream().mapToInt(Integer::intValue).sum()).isEqualTo(rows);
        assertThat(commands.collectionCommands().getOrDefault("aggregate:workload_claims", 0)).isBetween(1, 2);
        assertThat(commands.collectionCommands()).doesNotContainKeys("update:cluster_recovery_queue", "findAndModify:cluster_recovery_queue");
    }

    private ConfigurableApplicationContext start(NativeAppStorage storage, MongoRenewedTopology topology, String node,
            int seed, AtomicReference<CompletableFuture<CloudReadCommandProbe.Observation>> probe) {
        var args = new ArrayList<>(topology.arguments(node, seed));
        args.addAll(List.of("--logging.level.root=ERROR", "--tapstate.store.mongo.uri=" + storage.configurationUri(),
                "--tapstate.hz.jet.cooperative-thread-count=2", "--tapstate.converge.interval-ms=600000",
                "--tapstate.connectors.seed-dir=" + work.resolve("no-seeds"), "--tapstate.connectors.plugins-dir=" + work.resolve(node),
                "--tapstate.control.auth.jwt-secret=cluster-projection-test-signing"));
        return new SpringApplicationBuilder(Bootstrap.class).environment(CloudFixtureEnvironment.isolated())
                .listeners(NativeAppStorage.boundControlAdvertisement())
                .initializers(context -> context.getBeanFactory().registerSingleton("clusterProjectionProbe", probeFilter(probe)))
                .run(args.toArray(String[]::new));
    }

    private static FilterRegistrationBean<OncePerRequestFilter> probeFilter(
            AtomicReference<CompletableFuture<CloudReadCommandProbe.Observation>> probe) {
        var registration = new FilterRegistrationBean<OncePerRequestFilter>(new OncePerRequestFilter() {
            @Override protected void doFilterInternal(jakarta.servlet.http.HttpServletRequest request,
                    jakarta.servlet.http.HttpServletResponse response, jakarta.servlet.FilterChain chain)
                    throws jakarta.servlet.ServletException, java.io.IOException {
                var target = request.getHeader("X-Cluster-Projection-Probe") == null ? null : probe.get();
                if (target == null) {
                    chain.doFilter(request, response);
                    return;
                }
                try (var listener = new CloudReadCommandProbe()) {
                    try {
                        chain.doFilter(request, response);
                    } finally {
                        target.complete(listener.observation());
                    }
                }
            }
        });
        registration.setOrder(Integer.MIN_VALUE);
        return registration;
    }

    private record Read(Map<String, Object> body, CloudReadCommandProbe.Observation commands) {}

    private static Read read(HttpClient http, URI uri, String token,
            AtomicReference<CompletableFuture<CloudReadCommandProbe.Observation>> probe) throws Exception {
        var sample = new CompletableFuture<CloudReadCommandProbe.Observation>();
        probe.set(sample);
        try {
            var response = get(http, uri, token, true);
            assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
            var commands = sample.get(5, TimeUnit.SECONDS);
            assertThat(commands.completed()).isEqualTo(commands.started());
            var body = object(JsonReader.parse(response.body()));
            System.out.println("CLUSTER_PROJECTION_BUDGET count=" + pipelines(body).size() + " commands="
                    + commands.collectionCommands() + " batches=" + commands.cursorBatches());
            return new Read(body, commands);
        } finally {
            probe.set(null);
        }
    }

    private static HttpResponse<String> get(HttpClient http, URI uri, String token, boolean probe) throws Exception {
        var request = HttpRequest.newBuilder(uri.resolve(ENDPOINT)).timeout(Duration.ofSeconds(20));
        if (token != null) request.header("Authorization", "Bearer " + token);
        if (probe) request.header("X-Cluster-Projection-Probe", "true");
        return http.send(request.GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String postToken(HttpClient http, URI uri, String path, String token, Map<String, String> body, int status) throws Exception {
        var request = HttpRequest.newBuilder(uri.resolve(path)).header("Content-Type", "application/json").timeout(Duration.ofSeconds(20));
        if (token != null) request.header("Authorization", "Bearer " + token);
        var response = http.send(request.POST(HttpRequest.BodyPublishers.ofString(JsonWriter.write(body))).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(status);
        return (String) object(JsonReader.parse(response.body())).get("token");
    }

    private Map<String, Object> cli(URI endpoint, String token) throws Exception {
        var output = work.resolve("cluster-cli.json");
        var error = work.resolve("cluster-cli.stderr");
        var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Duser.home=" + work, "-cp", System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                "io.tapstate.cli.Cli", "--connect", endpoint.toString(), "cluster", "status", "-o", "json")
                .directory(work.toFile()).redirectOutput(output.toFile()).redirectError(error.toFile());
        builder.environment().put("TAPSTATE_TOKEN", token);
        var process = builder.start();
        try {
            assertThat(process.waitFor(30, TimeUnit.SECONDS)).isTrue();
            assertThat(process.exitValue()).as(Files.readString(error)).isZero();
            return object(JsonReader.parse(Files.readString(output)));
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }

    private Map<String, Object> compareCliToPeer(HttpClient http, URI peer, String token) throws Exception {
        var received = new AtomicReference<Map<String, Object>>();
        // Cluster preflight requires a reachable advertised address. The CLI requires TLS for
        // non-loopback HTTP seeds. Keep both checks and relay the peer's actual response on loopback.
        var listener = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        listener.createContext("/", exchange -> {
            try (exchange) {
                String path = exchange.getRequestURI().getPath();
                if (!Set.of("/healthz", "/version", "/.well-known/tapstate", ENDPOINT).contains(path)) {
                    exchange.sendResponseHeaders(404, -1);
                    return;
                }
                var request = HttpRequest.newBuilder(peer.resolve(path)).timeout(Duration.ofSeconds(20)).GET();
                String authorization = exchange.getRequestHeaders().getFirst("Authorization");
                if (authorization != null) request.header("Authorization", authorization);
                var response = http.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
                if (ENDPOINT.equals(path) && response.statusCode() == 200)
                    received.set(object(JsonReader.parse(new String(response.body(), java.nio.charset.StandardCharsets.UTF_8))));
                response.headers().firstValue("Content-Type").ifPresent(type -> exchange.getResponseHeaders().set("Content-Type", type));
                exchange.sendResponseHeaders(response.statusCode(), response.body().length);
                exchange.getResponseBody().write(response.body());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new java.io.IOException(interrupted);
            }
        });
        listener.start();
        try {
            var cli = cli(URI.create("http://127.0.0.1:" + listener.getAddress().getPort()), token);
            assertThat(received.get()).isNotNull();
            assertThat(cli).isEqualTo(withoutNulls(received.get()));
            return cli;
        } finally {
            listener.stop(0);
        }
    }

    private static Map<String, Object> clockIndependent(Map<String, Object> body) {
        var answer = new HashMap<>(body);
        var observed = new HashMap<>(object(body.get("observation")));
        observed.remove("measuredAt");
        answer.put("observation", observed);
        answer.put("members", ((List<?>) body.get("members")).stream().map(member -> {
            var facts = new HashMap<>(object(member));
            facts.remove("heartbeatDeadline");
            return facts;
        }).toList());
        return object(withoutNulls(answer));
    }

    private static Object withoutNulls(Object value) {
        if (value instanceof Map<?, ?> map) {
            var known = new HashMap<String, Object>();
            map.forEach((key, field) -> { if (field != null) known.put((String) key, withoutNulls(field)); });
            return known;
        }
        if (value instanceof List<?> list) return list.stream().map(ClusterProjectionReadBudgetIT::withoutNulls).toList();
        return value;
    }

    private static List<Map<String, Object>> pipelines(Map<String, Object> body) {
        return ((List<?>) body.get("pipelines")).stream().map(ClusterProjectionReadBudgetIT::object).toList();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> object(Object value) {
        return (Map<String, Object>) value;
    }
}
