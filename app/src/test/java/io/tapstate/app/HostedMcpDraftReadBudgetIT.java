package io.tapstate.app;

import io.tapstate.adapters.mongostore.CloudReadCommandProbe;
import io.tapstate.adapters.mongostore.MongoConfigurationBootstrap;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.hostedmcp.HostedMcpConfiguration;
import io.tapstate.hostedmcp.HostedMcpCredentialVerifier;
import io.tapstate.hostedmcp.HostedMcpReadAccess;
import io.tapstate.hostedmcp.HostedMcpReads;
import io.tapstate.hostedmcp.HostedMcpTrust;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftMutation;
import io.tapstate.testsupport.RequiresDocker;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;

@RequiresDocker
class HostedMcpDraftReadBudgetIT {
    private static final String CLUSTER = "draft-budget";
    private static final String ISSUER = "https://cloud.example.test";
    private final ObjectMapper json = new ObjectMapper();
    private final BlockingQueue<CloudReadCommandProbe.Observation> observations = new LinkedBlockingQueue<>();

    @Test
    void boundedHttpPagesUseTheConfigurationDraftProjection() throws Exception {
        try (var mongo = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))) {
            mongo.start();
            var settings = new MongoConnectionSettings(mongo.getReplicaSetUrl("hosted_drafts"), null, Duration.ofSeconds(5));
            try (var domain = MongoConfigurationBootstrap.prepare(settings, CLUSTER, "fixture", "fixture", 1);
                    var http = HttpClient.newHttpClient()) {
                var drafts = new PipelineDraftService(domain.drafts());
                putDrafts(drafts, 0, 200);
                var trust = new HostedMcpTrust(CLUSTER, ISSUER, URI.create(ISSUER + "/keys"));
                var reads = new HostedMcpReads(null, null, drafts, new AuditGate(ignored -> {
                    throw new AssertionError("Draft listing must not write an audit entry");
                }, Clock.systemUTC()));
                HostedMcpReadAccess measuredReads = (subject, cluster, operation, offset, limit) -> {
                    try (var probe = new CloudReadCommandProbe()) {
                        var result = reads.execute(subject, cluster, operation, offset, limit);
                        observations.add(probe.observation());
                        return result;
                    }
                };
                try (var app = new SpringApplicationBuilder(Application.class).environment(NativeAppStorage.isolatedEnvironment())
                        .initializers(context -> {
                            var beans = context.getBeanFactory();
                            beans.registerSingleton("hostedMcpTrust", trust);
                            beans.registerSingleton("fixtureDecoder", (JwtDecoder) this::fixtureClaim);
                            beans.registerSingleton("hostedMcpReads", measuredReads);
                        }).run("--server.address=127.0.0.1", "--server.port=0", "--logging.level.root=ERROR")) {
                    int port = ((WebServerApplicationContext) app).getWebServer().getPort();
                    var url = URI.create("http://127.0.0.1:" + port + "/mcp");
                    var small = page(http, url, 1);
                    var full = page(http, url, 200);
                    assertThat(full.get(0)).isEqualTo(small.get(0));
                    putDrafts(drafts, 200, 260);
                    assertThat(page(http, url, 200)).isEqualTo(full);
                }
            }
        }
    }

    private JsonNode page(HttpClient http, URI url, int limit) throws Exception {
        String body = """
                {"jsonrpc":"2.0","id":1,"method":"tools/call",
                 "params":{"name":"pipeline_draft_list","arguments":{"limit":%d}}}
                """.formatted(limit);
        String digest = HostedMcpCredentialVerifier.digest(body.getBytes(StandardCharsets.UTF_8));
        var request = HttpRequest.newBuilder(url).timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer " + digest)
                .header("Content-Type", "application/json").header("Accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", "2025-11-25")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        var items = json.readTree(response.body()).path("result").path("structuredContent").path("items");
        assertThat(items.size()).isEqualTo(limit);
        assertThat(items.get(0).path("pipelineId").asText()).isEqualTo("draft-000");
        var commands = observations.poll(5, TimeUnit.SECONDS);
        assertThat(commands).isNotNull();
        assertThat(commands.completed()).isEqualTo(commands.started());
        assertThat(commands.commands()).containsEntry("find", 1);
        assertThat(commands.commands().keySet()).isSubsetOf("find", "getMore");
        assertThat(commands.started()).isLessThanOrEqualTo(limit == 1 ? 1 : 2);
        assertThat(commands.bytes()).isLessThan(1024L + limit * 512L);
        return items;
    }

    private Jwt fixtureClaim(String digest) {
        Instant now = Instant.now();
        return Jwt.withTokenValue(digest).header("typ", "tapstate-mcp+jwt").header("alg", "RS256")
                .header("kid", "fixture").issuer(ISSUER).subject("member").jti("fixture")
                .audience(List.of("urn:tapstate:cloud:mcp:cluster:" + CLUSTER)).issuedAt(now.minusSeconds(1))
                .expiresAt(now.plusSeconds(20)).claim("profile", HostedMcpCredentialVerifier.PROFILE)
                .claim("org_id", "fixture").claim("cluster_id", CLUSTER).claim("scope", List.of("workload:read"))
                .claim("mcp_method", "tools/call").claim("mcp_tool", "pipeline_draft_list")
                .claim("body_sha256", digest).build();
    }

    private static void putDrafts(PipelineDraftService service, int from, int to) {
        var graph = new PipelineDraft.Graph(List.of(), List.of(), new PipelineDraft.Viewport(0, 0, 1));
        for (int index = from; index < to; index++) {
            var row = new PipelineDraft("draft-%03d".formatted(index), 1, 1, PipelineDraft.Mode.DAG, null, null,
                    graph, null, null, null, null, Instant.EPOCH, Instant.EPOCH, "fixture");
            assertThat(service.create(row)).isEqualTo(PipelineDraftMutation.CREATED);
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @Import(HostedMcpConfiguration.class)
    static class Application {
        @Bean
        @Primary
        HostedMcpCredentialVerifier budgetCredentials(HostedMcpTrust trust, JwtDecoder fixtureDecoder) {
            return new HostedMcpCredentialVerifier(trust, fixtureDecoder, Clock.systemUTC());
        }
    }
}
