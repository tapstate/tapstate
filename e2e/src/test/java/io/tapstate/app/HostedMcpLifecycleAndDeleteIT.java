package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationBootstrap;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.control.core.ArtifactError;
import io.tapstate.control.core.PipelineDraftError;
import io.tapstate.control.core.SourceError;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.lifecycle.LifecycleError;
import io.tapstate.core.model.SourceResource;
import io.tapstate.e2e.Await;
import io.tapstate.hostedmcp.HostedMcpCredentialVerifier;
import io.tapstate.hostedmcp.HostedMcpTrust;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageSetupScope;
import io.tapstate.testsupport.ContainerLabels;
import io.tapstate.testsupport.RequiresDocker;
import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
import java.net.URL;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.Signature;
import java.security.interfaces.RSAPublicKey;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;
import java.util.stream.Stream;
import java.util.zip.CRC32;
import java.util.zip.ZipEntry;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.beans.factory.support.RootBeanDefinition;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.jwt.JwtIssuerValidator;
import org.springframework.security.oauth2.jwt.JwtTimestampValidator;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * The declarative specification vocabulary cannot mint byte-bound hosted MCP RS256 request
 * credentials or assert HTTP 403 insufficient_scope challenges on Cloud /mcp.
 *
 * <p>Verifies Cloud Hosted MCP end-to-end against real Spring Boot + MongoDB 7:
 * Pipeline lifecycle execution ({@code pipeline_start}, {@code pipeline_pause},
 * {@code pipeline_resume}, {@code pipeline_stop}) and optimistic-concurrency resource deletion
 * ({@code pipeline_draft_delete}, {@code pipeline_delete}, {@code source_delete}) under
 * {@code workload:write}, strict exclusion and HTTP 403 refusal under {@code workload:read},
 * running/reference/precondition guards, MongoDB audit attribution, and zero credential disclosure.
 */
@RequiresDocker
class HostedMcpLifecycleAndDeleteIT {

    private static final String ISSUER = "https://cloud.example.test";
    private static final String KID = "hosted-lifecycle-e2e-key";
    private static final String ORGANIZATION = "123456789012345678901236";
    private static final String USER = "cloud-mcp-operator";
    private static final String SECRET_PASSWORD = "cloud-mcp-secret-sentinel";
    private static final String CONNECTOR_PACKAGE = "io/tapstate/e2e/connector/";
    private static final String SPEC_ENTRY = "e2e-file-spec.json";
    private static final String PDK_API_VERSION = "2.0.8";
    private static final String COMMIT_SHA = "a".repeat(40);
    private static final String SPEC_TEMPLATE =
            "{\"properties\":{\"id\":\"%s\"},"
                    + "\"configOptions\":{\"connection\":{\"type\":\"object\","
                    + "\"properties\":{\"uri\":{\"type\":\"string\",\"title\":\"URI\"},"
                    + "\"password\":{\"type\":\"string\",\"title\":\"Password\",\"x-component\":\"Password\"}}}},"
                    + "\"dataTypes\":{\"string\":{\"to\":\"TapString\",\"byte\":65535}}}";

    @TempDir
    Path directory;

    @Test
    void cloudHostedMcpExecutesPipelineLifecycleAndConditionalDeletesUnderWorkloadWriteOnly() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        KeyPair keys = generator.generateKeyPair();

        Path sourceDir = Files.createDirectory(directory.resolve("src-data"));
        Files.writeString(sourceDir.resolve("orders.csv"), "id,amount\n1,42\n");
        Path targetDir = Files.createDirectory(directory.resolve("tgt-data"));
        Path seedDir = buildCloudSeedRelease(directory.resolve("cloud-release"));

        try (var mongo = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
                .withCreateContainerCmdModifier(command -> command.getHostConfig()
                        .withMemory(512L * 1024 * 1024).withNanoCPUs(1_000_000_000L))) {
            ContainerLabels.configure(mongo);
            mongo.start();
            PreparedCloudStorage storage = prepareCloudStorage(mongo);

            try (var application = new SpringApplicationBuilder(Bootstrap.class)
                    .environment(isolatedEnvironment())
                    .initializers(context -> {
                        var verifierDef = new RootBeanDefinition(HostedMcpCredentialVerifier.class, () -> {
                            HostedMcpTrust trust = context.getBean(HostedMcpTrust.class);
                            NimbusJwtDecoder decoder = NimbusJwtDecoder
                                    .withPublicKey((RSAPublicKey) keys.getPublic())
                                    .validateType(false)
                                    .build();
                            decoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(
                                    new JwtTimestampValidator(HostedMcpCredentialVerifier.DEFAULT_CLOCK_SKEW),
                                    new JwtIssuerValidator(trust.issuer())));
                            return new HostedMcpCredentialVerifier(trust, decoder, Clock.systemUTC());
                        });
                        verifierDef.setPrimary(true);
                        ((BeanDefinitionRegistry) context.getBeanFactory())
                                .registerBeanDefinition("hostedMcpLifecycleVerifier", verifierDef);
                    })
                    .run(
                            "--server.address=127.0.0.1",
                            "--server.port=0",
                            "--logging.level.root=ERROR",
                            "--tapstate.cluster.id=" + storage.clusterId(),
                            "--tapstate.hz.member-port=0",
                            "--tapstate.hz.jet.cooperative-thread-count=2",
                            "--tapstate.cloud.base-url=" + ISSUER,
                            "--tapstate.cloud.token=hosted-lifecycle-machine-token",
                            "--tapstate.cloud.atlas-uri=" + storage.configurationUri(),
                            "--tapstate.cloud.cluster-id=" + storage.clusterId(),
                            "--tapstate.cloud.mcp.enabled=true",
                            "--tapstate.connectors.seed-dir=" + seedDir,
                            "--tapstate.connectors.plugins-dir=" + directory.resolve("plugins"),
                            "--SDK_STATUS_SENDER_ENABLED=false");
                 var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
                 var rawMongo = MongoClients.create(mongo.getReplicaSetUrl())) {
                application.getBean(StorageRoot.class).runtime().business().orElseThrow().awaitAvailability();
                int port = ((WebServerApplicationContext) application).getWebServer().getPort();
                URI mcpUri = URI.create("http://127.0.0.1:" + port + "/mcp");
                List<String> readOnly = List.of("workload:read");
                List<String> readWrite = List.of("workload:read", "workload:write");

                // 1. workload:read lists 22 read tools and NEVER exposes any of the 7 lifecycle/delete write tools.
                byte[] listBody = JsonWriter.write(Map.of(
                        "jsonrpc", "2.0", "id", 1, "method", "tools/list")).getBytes(StandardCharsets.UTF_8);
                HttpResponse<String> readListResp = postMcp(http, mcpUri, listBody,
                        hostedToken(keys, storage.clusterId(), listBody, "tools/list", null, readOnly));
                assertThat(readListResp.statusCode()).as(readListResp.body()).isEqualTo(200);
                List<String> readTools = toolNames(readListResp.body());
                assertThat(readTools).hasSize(22)
                        .doesNotContain(
                                "pipeline_start", "pipeline_stop", "pipeline_pause", "pipeline_resume",
                                "source_delete", "pipeline_delete", "pipeline_draft_delete",
                                "artifact_apply", "artifact_delete");

                // 2. workload:read calling any of the 7 write tools is refused with HTTP 403 insufficient_scope.
                for (String writeTool : List.of(
                        "pipeline_start", "pipeline_stop", "pipeline_pause", "pipeline_resume",
                        "source_delete", "pipeline_delete", "pipeline_draft_delete")) {
                    HttpResponse<String> denied = callTool(http, mcpUri, keys, storage.clusterId(),
                            writeTool, Map.of(), readOnly);
                    assertThat(denied.statusCode()).as(writeTool).isEqualTo(403);
                    assertThat(denied.headers().firstValue("WWW-Authenticate"))
                            .contains("Bearer error=\"insufficient_scope\", scope=\"workload:read workload:write\"");
                }

                // 3. workload:write lists all 36 tools including the 7 lifecycle/delete tools and keeps artifact_* closed.
                HttpResponse<String> writeListResp = postMcp(http, mcpUri, listBody,
                        hostedToken(keys, storage.clusterId(), listBody, "tools/list", null, readWrite));
                assertThat(writeListResp.statusCode()).as(writeListResp.body()).isEqualTo(200);
                List<String> writeTools = toolNames(writeListResp.body());
                assertThat(writeTools).hasSize(36)
                        .contains(
                                "pipeline_start", "pipeline_stop", "pipeline_pause", "pipeline_resume",
                                "source_delete", "pipeline_delete", "pipeline_draft_delete")
                        .doesNotContain("source_profile_list", "artifact_apply", "artifact_delete");

                // 4. Create a CDC Source (with secret credential) and verify secret redaction + schema discovery.
                HttpResponse<String> createdSource = callTool(http, mcpUri, keys, storage.clusterId(),
                        "source_create", Map.of(
                                "id", "crm_orders",
                                "connector", "mysql",
                                "mode", "cdc",
                                "tables", List.of(Map.of("type", "literal", "name", "orders")),
                                "config", Map.of("uri", sourceDir.toString(), "password", SECRET_PASSWORD)),
                        readWrite);
                assertThat(createdSource.statusCode()).isEqualTo(200);
                assertThat(isToolError(createdSource.body())).as(createdSource.body()).isFalse();
                assertThat(createdSource.body()).doesNotContain(SECRET_PASSWORD);
                String sourceHash = String.valueOf(structuredContent(createdSource.body()).get("contentHash"));
                assertThat(sourceHash).hasSize(64);

                HttpResponse<String> createdTarget = callTool(http, mcpUri, keys, storage.clusterId(),
                        "source_create", Map.of(
                                "id", "crm_target",
                                "connector", "mongodb",
                                "mode", "snapshot",
                                "config", Map.of("uri", targetDir.toString())),
                        readWrite);
                assertThat(createdTarget.statusCode()).isEqualTo(200);
                assertThat(isToolError(createdTarget.body())).as(createdTarget.body()).isFalse();

                HttpResponse<String> discovered = callTool(http, mcpUri, keys, storage.clusterId(),
                        "source_discover_schema", Map.of("id", "crm_orders"), readWrite);
                assertThat(discovered.statusCode()).isEqualTo(200);
                assertThat(isToolError(discovered.body())).as(discovered.body()).isFalse();
                assertThat(discovered.body()).doesNotContain(SECRET_PASSWORD);

                // 5. Draft-only delete via pipeline_draft_delete enforces expectedRevision and records audit.
                Map<String, Object> graph = Map.of(
                        "nodes", List.of(
                                Map.of("id", "src-orders", "type", "source", "sourceId", "crm_orders",
                                        "table", "orders", "config", Map.of(), "metadata", Map.of()),
                                Map.of("id", "tgt-orders", "type", "target", "sourceId", "crm_target",
                                        "table", "orders_out", "config", Map.of("onFullLoad", "clear"),
                                        "metadata", Map.of())),
                        "edges", List.of(Map.of("id", "e1", "source", "src-orders", "target", "tgt-orders")));

                HttpResponse<String> tempDraft = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_draft_create", Map.of(
                                "pipelineId", "temp_draft", "mode", "dag", "name", "Disposable", "graph", graph),
                        readWrite);
                assertThat(isToolError(tempDraft.body())).as(tempDraft.body()).isFalse();

                HttpResponse<String> staleDraftDelete = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_draft_delete", Map.of("pipelineId", "temp_draft", "expectedRevision", 99), readWrite);
                assertThat(isToolError(staleDraftDelete.body())).as(staleDraftDelete.body()).isTrue();
                assertThat(structuredContent(staleDraftDelete.body()))
                        .containsEntry("code", PipelineDraftError.REVISION_CONFLICT.code());

                HttpResponse<String> okDraftDelete = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_draft_delete", Map.of("pipelineId", "temp_draft", "expectedRevision", 1), readWrite);
                assertThat(isToolError(okDraftDelete.body())).as(okDraftDelete.body()).isFalse();
                assertThat(structuredContent(okDraftDelete.body()))
                        .containsEntry("deleted", true)
                        .containsEntry("pipelineId", "temp_draft")
                        .containsEntry("kind", "pipeline-draft")
                        .containsEntry("expectedRevision", 1L);

                HttpResponse<String> missingDraftAfterDelete = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_draft_get", Map.of("pipelineId", "temp_draft"), readOnly);
                assertThat(isToolError(missingDraftAfterDelete.body())).isTrue();
                assertThat(structuredContent(missingDraftAfterDelete.body()))
                        .containsEntry("code", PipelineDraftError.NOT_FOUND.code());

                // 6. Create & publish Pipeline, then exercise start -> pause -> resume -> stop + running/ref guards.
                HttpResponse<String> liveDraft = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_draft_create", Map.of(
                                "pipelineId", "orders_sync", "mode", "dag", "name", "Orders Sync", "graph", graph),
                        readWrite);
                assertThat(isToolError(liveDraft.body())).as(liveDraft.body()).isFalse();

                HttpResponse<String> published = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_draft_publish", Map.of("pipelineId", "orders_sync", "revision", 1), readWrite);
                assertThat(isToolError(published.body())).as(published.body()).isFalse();
                String pipelineHash = String.valueOf(structuredContent(published.body()).get("artifactHash"));
                assertThat(pipelineHash).hasSize(64);

                HttpResponse<String> started = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_start", Map.of("id", "orders_sync"), readWrite);
                assertThat(started.statusCode()).isEqualTo(200);
                assertThat(isToolError(started.body())).as(started.body()).isFalse();
                assertThat(structuredContent(started.body())).containsEntry("targetState", "RUNNING");
                awaitState(http, mcpUri, keys, storage.clusterId(), "orders_sync", readOnly, "RUNNING");

                // Cannot delete a running Pipeline or a Source still referenced by a Pipeline.
                HttpResponse<String> deleteWhileRunning = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_delete", Map.of(
                                "id", "orders_sync",
                                "expectedContentHash", pipelineHash,
                                "expectedDraftRevision", 1),
                        readWrite);
                assertThat(isToolError(deleteWhileRunning.body())).as(deleteWhileRunning.body()).isTrue();
                assertThat(structuredContent(deleteWhileRunning.body()))
                        .containsEntry("code", ArtifactError.PIPELINE_NOT_STOPPED.code());

                HttpResponse<String> deleteReferencedSource = callTool(http, mcpUri, keys, storage.clusterId(),
                        "source_delete", Map.of("id", "crm_orders", "expectedContentHash", sourceHash), readWrite);
                assertThat(isToolError(deleteReferencedSource.body())).as(deleteReferencedSource.body()).isTrue();
                assertThat(structuredContent(deleteReferencedSource.body()))
                        .containsEntry("code", SourceError.IN_USE.code());

                HttpResponse<String> paused = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_pause", Map.of("id", "orders_sync"), readWrite);
                assertThat(isToolError(paused.body())).as(paused.body()).isFalse();
                assertThat(structuredContent(paused.body())).containsEntry("targetState", "PAUSED");
                awaitState(http, mcpUri, keys, storage.clusterId(), "orders_sync", readOnly, "PAUSED");

                HttpResponse<String> resumed = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_resume", Map.of("id", "orders_sync"), readWrite);
                assertThat(isToolError(resumed.body())).as(resumed.body()).isFalse();
                assertThat(structuredContent(resumed.body())).containsEntry("targetState", "RUNNING");
                awaitState(http, mcpUri, keys, storage.clusterId(), "orders_sync", readOnly, "RUNNING");

                // pipeline_stop without purgeState is refused with lifecycle.purge-state-not-stated.
                HttpResponse<String> stopMissingPurge = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_stop", Map.of("id", "orders_sync"), readWrite);
                assertThat(isToolError(stopMissingPurge.body())).isTrue();
                assertThat(structuredContent(stopMissingPurge.body()))
                        .containsEntry("code", LifecycleError.PURGE_STATE_NOT_STATED.code());

                HttpResponse<String> stopped = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_stop", Map.of("id", "orders_sync", "purgeState", true), readWrite);
                assertThat(isToolError(stopped.body())).as(stopped.body()).isFalse();
                assertThat(structuredContent(stopped.body())).containsEntry("targetState", "STOPPED");

                awaitState(http, mcpUri, keys, storage.clusterId(), "orders_sync", readOnly, "STOPPED");

                // 7. pipeline_delete enforces draft revision & artifact hash preconditions, then deletes both.
                HttpResponse<String> omitDraftWhenPresent = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_delete", Map.of("id", "orders_sync", "expectedContentHash", pipelineHash), readWrite);
                assertThat(isToolError(omitDraftWhenPresent.body())).as(omitDraftWhenPresent.body()).isTrue();
                assertThat(structuredContent(omitDraftWhenPresent.body()))
                        .containsEntry("code", PipelineDraftError.REVISION_CONFLICT.code());

                HttpResponse<String> staleHashDelete = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_delete", Map.of(
                                "id", "orders_sync",
                                "expectedContentHash", "0".repeat(64),
                                "expectedDraftRevision", 1),
                        readWrite);
                assertThat(isToolError(staleHashDelete.body())).as(staleHashDelete.body()).isTrue();
                assertThat(structuredContent(staleHashDelete.body()))
                        .containsEntry("code", ArtifactError.VERSION_CONFLICT.code());

                HttpResponse<String> deletedPipeline = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_delete", Map.of(
                                "id", "orders_sync",
                                "expectedContentHash", pipelineHash,
                                "expectedDraftRevision", 1),
                        readWrite);
                assertThat(isToolError(deletedPipeline.body())).as(deletedPipeline.body()).isFalse();
                assertThat(structuredContent(deletedPipeline.body()))
                        .containsEntry("deleted", true)
                        .containsEntry("id", "orders_sync")
                        .containsEntry("kind", "pipeline")
                        .containsEntry("draftDeleted", true)
                        .containsEntry("expectedDraftRevision", 1L);

                // 8. Second Pipeline: discard draft first, then delete Pipeline with omitted expectedDraftRevision ("none").
                HttpResponse<String> draftTwo = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_draft_create", Map.of(
                                "pipelineId", "orders_nodraft", "mode", "dag", "name", "No Draft Delete", "graph", graph),
                        readWrite);
                assertThat(isToolError(draftTwo.body())).as(draftTwo.body()).isFalse();
                HttpResponse<String> publishedTwo = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_draft_publish", Map.of("pipelineId", "orders_nodraft", "revision", 1), readWrite);
                assertThat(isToolError(publishedTwo.body())).as(publishedTwo.body()).isFalse();
                String pipelineTwoHash = String.valueOf(structuredContent(publishedTwo.body()).get("artifactHash"));

                HttpResponse<String> discardDraftTwo = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_draft_delete", Map.of("pipelineId", "orders_nodraft", "expectedRevision", 1), readWrite);
                assertThat(isToolError(discardDraftTwo.body())).as(discardDraftTwo.body()).isFalse();
                // Applied Pipeline artifact still exists after discarding only its draft.
                HttpResponse<String> stillApplied = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_get", Map.of("id", "orders_nodraft"), readOnly);
                assertThat(isToolError(stillApplied.body())).as(stillApplied.body()).isFalse();

                HttpResponse<String> deletedNoDraft = callTool(http, mcpUri, keys, storage.clusterId(),
                        "pipeline_delete", Map.of(
                                "id", "orders_nodraft",
                                "expectedContentHash", pipelineTwoHash),
                        readWrite);
                assertThat(isToolError(deletedNoDraft.body())).as(deletedNoDraft.body()).isFalse();
                assertThat(structuredContent(deletedNoDraft.body()))
                        .containsEntry("deleted", true)
                        .containsEntry("id", "orders_nodraft")
                        .containsEntry("kind", "pipeline")
                        .containsEntry("draftDeleted", false)
                        .doesNotContainKey("expectedDraftRevision");

                // 9. Now that no Pipeline references crm_orders, source_delete enforces stale hash then deletes it.
                HttpResponse<String> staleSourceDelete = callTool(http, mcpUri, keys, storage.clusterId(),
                        "source_delete", Map.of("id", "crm_orders", "expectedContentHash", "0".repeat(64)), readWrite);
                assertThat(isToolError(staleSourceDelete.body())).isTrue();
                assertThat(structuredContent(staleSourceDelete.body()))
                        .containsEntry("code", SourceError.VERSION_CONFLICT.code());
                assertThat(staleSourceDelete.body()).doesNotContain(SECRET_PASSWORD);

                HttpResponse<String> deletedSource = callTool(http, mcpUri, keys, storage.clusterId(),
                        "source_delete", Map.of("id", "crm_orders", "expectedContentHash", sourceHash), readWrite);
                assertThat(isToolError(deletedSource.body())).as(deletedSource.body()).isFalse();
                assertThat(deletedSource.body()).doesNotContain(SECRET_PASSWORD);
                assertThat(structuredContent(deletedSource.body()))
                        .containsEntry("deleted", true)
                        .containsEntry("id", "crm_orders")
                        .containsEntry("kind", "source")
                        .containsEntry("expectedContentHash", sourceHash);

                // 10. Verify real MongoDB audit trail captured authenticated caller identity across mutations.
                var audits = rawMongo.getDatabase(storage.configurationDatabase()).getCollection("audit");
                for (String expectedOp : List.of(
                        "pipeline.start", "pipeline.pause", "pipeline.resume", "pipeline.stop",
                        "pipeline.delete", "pipeline-draft.delete")) {
                    long count = audits.countDocuments(new Document("operationId", expectedOp)
                            .append("principal", USER));
                    assertThat(count).as("audit count for %s", expectedOp).isGreaterThanOrEqualTo(1L);
                }
                long sourceDeleteAudits = audits.countDocuments(new Document("operationId", "artifact.delete")
                        .append("principal", USER)
                        .append("resourceId", "crm_orders"));
                assertThat(sourceDeleteAudits).as("audit count for source_delete").isGreaterThanOrEqualTo(1L);
            }
        }
    }

    private static void awaitState(
            HttpClient http, URI mcpUri, KeyPair keys, String clusterId, String pipelineId,
            List<String> scopes, String expectedState) {
        AtomicReference<String> lastBody = new AtomicReference<>("");
        Await.until("pipeline " + pipelineId + " to reach " + expectedState, Duration.ofSeconds(30), () -> {
            try {
                HttpResponse<String> status = callTool(http, mcpUri, keys, clusterId,
                        "pipeline_status", Map.of("id", pipelineId), scopes);
                String body = status.body();
                lastBody.set(body);
                return status.statusCode() == 200
                        && !isToolError(body)
                        && expectedState.equals(structuredContent(body).get("state"));
            } catch (IOException error) {
                lastBody.set("IOException: " + error.getMessage());
                return false;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted while awaiting " + expectedState, interrupted);
            }
        }, lastBody::get);
    }

    private static Path buildCloudSeedRelease(Path releaseRoot) throws Exception {
        Path connectorsDir = Files.createDirectories(releaseRoot.resolve("connectors"));
        Path releaseDir = Files.createDirectories(releaseRoot.resolve("release"));
        List<Map<String, Object>> lockEntries = new ArrayList<>();
        for (String id : List.of("mongodb", "mysql", "postgres", "mongodb-atlas")) {
            Path jar = buildConnectorJar(connectorsDir, id);
            byte[] bytes = Files.readAllBytes(jar);
            String sha256 = sha256Hex(bytes);
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("id", id);
            entry.put("groupId", "io.tapdata");
            entry.put("artifactId", id + "-connector");
            entry.put("version", "2.5.0");
            entry.put("bytes", (long) bytes.length);
            entry.put("sha256", sha256);
            entry.put("upstreamRevision", COMMIT_SHA);
            entry.put("pdkApiVersion", PDK_API_VERSION);
            entry.put("specPath", SPEC_ENTRY);
            lockEntries.add(entry);
        }
        Map<String, Object> lock = new LinkedHashMap<>();
        lock.put("schemaVersion", 3);
        lock.put("connectors", lockEntries);
        lock.put("licenseFiles", List.of());
        Files.writeString(releaseDir.resolve("connectors.lock.json"), JsonWriter.write(lock), StandardCharsets.UTF_8);
        return connectorsDir;
    }

    private static Path buildConnectorJar(Path connectorsDir, String connectorId) throws Exception {
        Path jar = connectorsDir.resolve(connectorId + "-connector.jar");
        URL pkgUrl = HostedMcpLifecycleAndDeleteIT.class.getClassLoader().getResource(CONNECTOR_PACKAGE);
        if (pkgUrl == null) {
            throw new IllegalStateException("missing connector package on test classpath: " + CONNECTOR_PACKAGE);
        }
        Path classes = Path.of(pkgUrl.toURI());
        Manifest manifest = new Manifest();
        Attributes attrs = manifest.getMainAttributes();
        attrs.put(Attributes.Name.MANIFEST_VERSION, "1.0");
        attrs.put(Attributes.Name.IMPLEMENTATION_VERSION, "2.5.0");
        attrs.put(Attributes.Name.IMPLEMENTATION_TITLE, connectorId + "-connector");
        attrs.put(new Attributes.Name("Git-Commit-Id"), COMMIT_SHA);
        attrs.put(new Attributes.Name("PDK-API-Version"), PDK_API_VERSION);
        try (OutputStream out = Files.newOutputStream(jar);
             JarOutputStream jos = new JarOutputStream(out, manifest)) {
            List<Path> classFiles;
            try (Stream<Path> stream = Files.list(classes)) {
                classFiles = stream.filter(Files::isRegularFile).sorted().toList();
            }
            for (Path file : classFiles) {
                jos.putNextEntry(new JarEntry(CONNECTOR_PACKAGE + file.getFileName()));
                Files.copy(file, jos);
                jos.closeEntry();
            }
            jos.putNextEntry(new JarEntry(SPEC_ENTRY));
            jos.write(SPEC_TEMPLATE.formatted(connectorId).getBytes(StandardCharsets.UTF_8));
            jos.closeEntry();

            // CloudConnectorSeedReadiness enforces a 1 MiB minimum bundle size for published connector JARs.
            byte[] padding = new byte[1_048_576];
            CRC32 crc = new CRC32();
            crc.update(padding);
            JarEntry padEntry = new JarEntry("META-INF/fixture-padding.bin");
            padEntry.setMethod(ZipEntry.STORED);
            padEntry.setSize(padding.length);
            padEntry.setCompressedSize(padding.length);
            padEntry.setCrc(crc.getValue());
            jos.putNextEntry(padEntry);
            jos.write(padding);
            jos.closeEntry();
        }
        return jar;
    }

    private static StandardEnvironment isolatedEnvironment() {
        var environment = new StandardEnvironment();
        environment.getPropertySources().remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
        environment.getPropertySources().remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
        return environment;
    }

    private static PreparedCloudStorage prepareCloudStorage(MongoDBContainer mongo) {
        String suffix = Long.toUnsignedString(System.nanoTime(), 16);
        String clusterId = "cloud-mcp-" + suffix;
        String configUri = mongo.getReplicaSetUrl("cloud_mcp_config_" + suffix);
        String cacheUri = mongo.getReplicaSetUrl("cloud_mcp_cache_" + suffix);
        String masterUri = mongo.getReplicaSetUrl("cloud_mcp_master_" + suffix);
        String configDb = new ConnectionString(configUri).getDatabase();
        String cacheDb = new ConnectionString(cacheUri).getDatabase();
        var setup = new StorageSetupScope(clusterId, "fixture-installation", "fixture-setup", 1);
        var cache = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, cacheUri, cacheDb, null);
        try (var configuration = MongoConfigurationBootstrap.prepare(
                new MongoConnectionSettings(configUri, null, Duration.ofSeconds(5)),
                setup.clusterId(), setup.installationId(), setup.operationId(), 1)) {
            var target = new SourceResource(
                    StorageBinding.defaultSourceId(StorageBinding.Mode.CLOUD),
                    null, "mongodb", Map.of("isUri", true, "uri", masterUri), null, null, null, null);
            var initial = configuration.bindings().commitWithFirstCache(
                    setup, StorageBinding.Mode.CLOUD, cache, target);
            try (var domain = MongoCacheDomain.connect(cache, Duration.ofSeconds(5), "cloud-mcp-fixture")) {
                domain.prepareFirstAuth(initial.firstCreation().orElseThrow());
                domain.prepareInitialBusiness(initial.preparation(), () -> { });
            }
            configuration.bindings().complete(setup);
            return new PreparedCloudStorage(clusterId, configUri, configDb);
        }
    }

    private record PreparedCloudStorage(String clusterId, String configurationUri, String configurationDatabase) { }

    private static HttpResponse<String> callTool(
            HttpClient http, URI mcpUri, KeyPair keys, String clusterId,
            String toolName, Map<String, Object> arguments, List<String> scopes)
            throws IOException, InterruptedException {
        byte[] body = JsonWriter.write(Map.of(
                "jsonrpc", "2.0",
                "id", 2,
                "method", "tools/call",
                "params", Map.of("name", toolName, "arguments", arguments))).getBytes(StandardCharsets.UTF_8);
        String token = hostedToken(keys, clusterId, body, "tools/call", toolName, scopes);
        return postMcp(http, mcpUri, body, token);
    }

    private static HttpResponse<String> postMcp(HttpClient http, URI mcpUri, byte[] body, String token)
            throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(mcpUri)
                .timeout(Duration.ofSeconds(30))
                .header("Authorization", "Bearer " + token)
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", "2025-11-25")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    @SuppressWarnings("unchecked")
    private static List<String> toolNames(String body) {
        Map<?, ?> root = (Map<?, ?>) JsonReader.parse(body);
        Map<?, ?> result = (Map<?, ?>) root.get("result");
        List<Map<String, Object>> tools = (List<Map<String, Object>>) result.get("tools");
        return tools.stream().map(tool -> String.valueOf(tool.get("name"))).toList();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> structuredContent(String body) {
        Map<?, ?> root = (Map<?, ?>) JsonReader.parse(body);
        Map<?, ?> result = (Map<?, ?>) root.get("result");
        return (Map<String, Object>) result.get("structuredContent");
    }

    private static boolean isToolError(String body) {
        Map<?, ?> root = (Map<?, ?>) JsonReader.parse(body);
        Map<?, ?> result = (Map<?, ?>) root.get("result");
        return Boolean.TRUE.equals(result.get("isError"));
    }

    private static String hostedToken(
            KeyPair keys, String clusterId, byte[] body, String mcpMethod, String mcpTool, List<String> scopes) {
        Instant now = Instant.now();
        Map<String, Object> claims = new LinkedHashMap<>();
        claims.put("iss", ISSUER);
        claims.put("sub", USER);
        claims.put("aud", List.of("urn:tapstate:cloud:mcp:cluster:" + clusterId));
        claims.put("iat", now.minusSeconds(1).getEpochSecond());
        claims.put("exp", now.plusSeconds(25).getEpochSecond());
        claims.put("jti", "call-" + UUID.randomUUID());
        claims.put("profile", HostedMcpCredentialVerifier.PROFILE);
        claims.put("org_id", ORGANIZATION);
        claims.put("cluster_id", clusterId);
        claims.put("scope", scopes);
        claims.put("mcp_method", mcpMethod);
        if (mcpTool != null) {
            claims.put("mcp_tool", mcpTool);
        }
        claims.put("body_sha256", sha256Hex(body));
        return signJwt(keys, Map.of("typ", "tapstate-mcp+jwt", "alg", "RS256", "kid", KID), claims);
    }

    private static String signJwt(KeyPair keys, Map<String, Object> header, Map<String, Object> claims) {
        String encodedHeader = base64Url(JsonWriter.write(header).getBytes(StandardCharsets.UTF_8));
        String encodedPayload = base64Url(JsonWriter.write(claims).getBytes(StandardCharsets.UTF_8));
        String unsigned = encodedHeader + "." + encodedPayload;
        try {
            Signature signature = Signature.getInstance("SHA256withRSA");
            signature.initSign(keys.getPrivate());
            signature.update(unsigned.getBytes(StandardCharsets.US_ASCII));
            return unsigned + "." + base64Url(signature.sign());
        } catch (GeneralSecurityException failure) {
            throw new AssertionError("failed to sign fixture JWT", failure);
        }
    }

    private static String sha256Hex(byte[] body) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(body));
        } catch (GeneralSecurityException unavailable) {
            throw new IllegalStateException("SHA-256 is unavailable", unavailable);
        }
    }

    private static String base64Url(byte[] value) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(value);
    }
}
