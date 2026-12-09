package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapstate.control.client.ControlResponse;
import io.tapstate.control.client.RequestBudget;
import io.tapstate.control.core.ApplyService;
import io.tapstate.control.core.ArtifactMutationService;
import io.tapstate.control.core.ArtifactQueryService;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.PipelinePreviewService;
import io.tapstate.control.core.PlanAdvisories;
import io.tapstate.control.core.SchemaDerivation;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.SourceProjectionService;
import io.tapstate.control.core.SourceRepresentation;
import io.tapstate.control.core.SourceSchemaQueryService;
import io.tapstate.control.core.TapstatePrincipal;
import io.tapstate.control.core.VerifiedToken;
import io.tapstate.control.restapi.RestApiConfiguration;
import io.tapstate.control.restapi.TapstateSecurityContexts;
import io.tapstate.core.catalog.TapstateCatalog;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.mcpcore.McpOperationExecutor;
import io.tapstate.mcpcore.McpResult;
import io.tapstate.mcpcore.VariableExpander;
import io.tapstate.mcphttp.OnPremMcpConcurrency;
import io.tapstate.runtime.probe.PipelinePreviewEvent;
import io.tapstate.runtime.probe.PipelinePreviewProbe;
import io.tapstate.runtime.probe.PipelinePreviewStream;
import io.tapstate.spi.store.ArtifactMutation;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.SchemaStore;
import jakarta.servlet.ServletContext;
import java.time.Clock;
import java.util.ArrayDeque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.FilterType;
import org.springframework.context.annotation.Import;
import org.springframework.web.servlet.DispatcherServlet;

class OnPremMcpModeSwitchTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(ConditionProbeConfiguration.class);

    @Test
    void onPremConditionMatchesOnlyWhenNoCloudSettingsArePresent() {
        runner.run(context -> assertThat(context).hasBean("onPremMarker"));

        runner.withPropertyValues("tapstate.cloud.base-url=https://cloud.example.test")
                .run(context -> assertThat(context).doesNotHaveBean("onPremMarker"));

        runner.withPropertyValues("tapstate.cloud.cluster-id=cluster-1")
                .run(context -> assertThat(context).doesNotHaveBean("onPremMarker"));

        runner.withPropertyValues("CLUSTER_ID=cluster-env")
                .run(context -> assertThat(context).doesNotHaveBean("onPremMarker"));
    }

    @Test
    void propertiesDefaultToEnabledAndBoundedConcurrency() {
        OnPremMcpProperties properties = new OnPremMcpProperties();
        assertThat(properties.isEnabled()).isTrue();
        assertThat(properties.getMaxConcurrentCalls()).isEqualTo(OnPremMcpConcurrency.DEFAULT_MAX_CONCURRENT_CALLS);
    }

    @Test
    void inProcessTransportDecodesResponsesAndRejectsUnsupportedPathsAndStorageCalls() {
        ControlResponse success = InProcessMvcControlTransport.decode(200, "{\"ok\":true}");
        assertThat(success).isInstanceOf(ControlResponse.Success.class);
        assertThat(((ControlResponse.Success) success).body()).isEqualTo(Map.of("ok", true));

        ControlResponse emptyNotFound = InProcessMvcControlTransport.decode(404, "");
        assertThat(emptyNotFound).isInstanceOf(ControlResponse.Rejected.class);
        assertThat(((ControlResponse.Rejected) emptyNotFound).status()).isEqualTo(404);

        ControlResponse codedError = InProcessMvcControlTransport.decode(409,
                "{\"code\":\"source.conflict\",\"message\":\"Hash mismatch\",\"params\":{\"id\":\"orders\"},\"extra\":1}");
        assertThat(codedError).isInstanceOf(ControlResponse.Rejected.class);
        ControlResponse.Rejected rejected = (ControlResponse.Rejected) codedError;
        assertThat(rejected.code()).isEqualTo("source.conflict");
        assertThat(rejected.message()).isEqualTo("Hash mismatch");
        assertThat(rejected.params()).containsEntry("id", "orders");
        assertThat(rejected.detail()).containsEntry("extra", 1L);

        InProcessMvcControlTransport transport = new InProcessMvcControlTransport(
                Mockito.mock(DispatcherServlet.class),
                Mockito.mock(ServletContext.class));
        assertThatThrownBy(() -> transport.get("/auth/login"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> transport.post("/mcp", Map.of(), RequestBudget.LIGHT))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> transport.put("/mcp", Map.of(), RequestBudget.LIGHT, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> transport.executeStorage("storage.status", Map.of()))
                .isInstanceOf(UnsupportedOperationException.class);

        ControlResponse ndjsonOk = InProcessMvcControlTransport.decodeNdjson(200,
                "{\"kind\":\"run.accepted\"}\n{\"kind\":\"run.completed\",\"payload\":{\"rowCount\":1}}\n");
        assertThat(ndjsonOk).isInstanceOfSatisfying(ControlResponse.Success.class, ok ->
                assertThat(ok.body()).isEqualTo(List.of(
                        Map.of("kind", "run.accepted"),
                        Map.of("kind", "run.completed", "payload", Map.of("rowCount", 1L)))));
        assertThat(InProcessMvcControlTransport.decodeNdjson(200, "not-json"))
                .isInstanceOf(ControlResponse.Unreachable.class);
        assertThat(InProcessMvcControlTransport.decodeNdjson(400, "{\"code\":\"TS0210001\",\"message\":\"bad\"}"))
                .isInstanceOfSatisfying(ControlResponse.Rejected.class, rej ->
                        assertThat(rej.code()).isEqualTo("TS0210001"));
    }

    @Test
    void inProcessTransportStreamsAsyncPipelinePreviewOverRealSpringMvcAndClosesSessions() {
        try (var context = new SpringApplicationBuilder(PreviewMvcApp.class)
                .run("--server.address=127.0.0.1", "--server.port=0", "--spring.main.banner-mode=off",
                        "--logging.level.root=ERROR")) {
            DispatcherServlet servlet = context.getBean(DispatcherServlet.class);
            ServletContext servletContext = context.getBean(ServletContext.class);
            PreviewProbeFixture probe = context.getBean(PreviewProbeFixture.class);

            InProcessMvcControlTransport transport = new InProcessMvcControlTransport(servlet, servletContext);
            McpOperationExecutor executor = new McpOperationExecutor(transport, VariableExpander.disabled());

            // 1. Explicit drafts over real async StreamingResponseBody (OP machine token READ scope).
            TapstatePrincipal opRead = TapstatePrincipal.machineToken(new VerifiedToken("token:read-1", Scope.READ));
            McpResult explicit = TapstateSecurityContexts.runAs(opRead, null, () -> executor.execute(
                    ControlOperations.PIPELINE_PREVIEW,
                    Map.of(
                            "pipelineId", "preview",
                            "rootLimit", 5,
                            "drafts", List.of(
                                    Map.of("content", PREVIEW_SOURCE),
                                    Map.of("content", PREVIEW_TARGET),
                                    Map.of("content", PREVIEW_PIPELINE)))));
            assertThat(explicit.error()).as(String.valueOf(explicit.body())).isFalse();
            assertThat(explicit.body())
                    .containsEntry("status", "completed")
                    .containsEntry("pipelineId", "preview")
                    .containsEntry("outputId", "output")
                    .containsEntry("outputKind", "sync")
                    .containsEntry("rootLimit", 5)
                    .containsEntry("rowCount", 1L);
            assertThat((List<?>) explicit.body().get("steps")).hasSize(1);
            assertThat(((Map<?, ?>) explicit.body().get("result")).get("documents"))
                    .isEqualTo(List.of(Map.of("id", 1L, "status", "PAID")));
            assertThat(probe.cancelCalls.get()).isEqualTo(1);

            // 2. Omitted drafts resolves the applied Pipeline via ArtifactController under Cloud session READ scope.
            TapstatePrincipal cloudRead = TapstatePrincipal.cloudSession(new VerifiedToken("user-cloud", Scope.READ));
            McpResult applied = TapstateSecurityContexts.runAs(cloudRead, null, () -> executor.execute(
                    ControlOperations.PIPELINE_PREVIEW,
                    Map.of("pipelineId", "preview", "rootLimit", 3)));
            assertThat(applied.error()).as(String.valueOf(applied.body())).isFalse();
            assertThat(applied.body())
                    .containsEntry("status", "completed")
                    .containsEntry("pipelineId", "preview")
                    .containsEntry("rootLimit", 3)
                    .containsEntry("rowCount", 1L);
            assertThat(probe.cancelCalls.get()).isEqualTo(2);

            // 3. run.failed terminal event surfaces as a coded MCP tool error and closes the session.
            probe.failNext.set(true);
            McpResult failed = TapstateSecurityContexts.runAs(opRead, null, () -> executor.execute(
                    ControlOperations.PIPELINE_PREVIEW,
                    Map.of("pipelineId", "preview", "rootLimit", 2)));
            assertThat(failed.error()).isTrue();
            assertThat(failed.body())
                    .containsEntry("code", "TS0140099")
                    .containsEntry("message", "Preview refused safely");
            assertThat(probe.cancelCalls.get()).isEqualTo(3);

            // 4. Unknown applied pipeline returns clean MALFORMED_REQUEST without opening a preview session.
            McpResult missing = TapstateSecurityContexts.runAs(opRead, null, () -> executor.execute(
                    ControlOperations.PIPELINE_PREVIEW,
                    Map.of("pipelineId", "does_not_exist")));
            assertThat(missing.error()).isTrue();
            assertThat(missing.body()).containsEntry("code", ControlError.MALFORMED_REQUEST.code());
            assertThat(probe.cancelCalls.get()).isEqualTo(3);

            // 5. Direct Web-form source_create -> source_get -> source_update through real SourceController + PUT If-Match.
            TapstatePrincipal opWrite = TapstatePrincipal.machineToken(new VerifiedToken("token:write-1", Scope.WRITE));
            McpResult createdSource = TapstateSecurityContexts.runAs(opWrite, null, () -> executor.execute(
                    ControlOperations.SOURCE_CREATE,
                    Map.of(
                            "id", "mvc_mysql",
                            "connector", "mysql",
                            "mode", "cdc",
                            "metadata", Map.of("description", "Direct Web-form source"),
                            "config", Map.of("host", "db.example", "port", 3306, "database", "orders",
                                    "username", "app", "password", "${PATH}"))));
            assertThat(createdSource.error()).as(String.valueOf(createdSource.body())).isFalse();
            assertThat(createdSource.body()).containsEntry("id", "mvc_mysql").containsEntry("mode", "cdc");
            assertThat(createdSource.body().get("configuredSecrets")).isEqualTo(List.of("password"));
            assertThat(String.valueOf(createdSource.body())).doesNotContain("${PATH}");
            String hashV1 = String.valueOf(createdSource.body().get("contentHash"));

            ArtifactStore store = context.getBean(ArtifactStore.class);
            SourceResource storedV1 = (SourceResource) store.get("mvc_mysql").orElseThrow();
            assertThat(storedV1.config()).containsEntry("password", "${PATH}");

            McpResult gotSource = TapstateSecurityContexts.runAs(opRead, null, () -> executor.execute(
                    ControlOperations.SOURCE_GET, Map.of("id", "mvc_mysql")));
            assertThat(gotSource.error()).as(String.valueOf(gotSource.body())).isFalse();
            assertThat(gotSource.body()).containsEntry("contentHash", hashV1);
            assertThat(String.valueOf(gotSource.body())).doesNotContain("${PATH}");

            McpResult updatedSource = TapstateSecurityContexts.runAs(opWrite, null, () -> executor.execute(
                    ControlOperations.SOURCE_UPDATE,
                    Map.of(
                            "id", "mvc_mysql",
                            "expectedContentHash", hashV1,
                            "tables", List.of(Map.of("type", "literal", "name", "orders")))));
            assertThat(updatedSource.error()).as(String.valueOf(updatedSource.body())).isFalse();
            assertThat(updatedSource.body().get("contentHash")).isNotEqualTo(hashV1);
            SourceResource storedV2 = (SourceResource) store.get("mvc_mysql").orElseThrow();
            assertThat(storedV2.config()).containsEntry("password", "${PATH}");
            assertThat(storedV2.tables()).hasSize(1);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @Conditional(OnPremDeploymentCondition.class)
    static class ConditionProbeConfiguration {
        @Bean
        String onPremMarker() {
            return "on-prem";
        }
    }

    static final class PreviewProbeFixture implements PipelinePreviewProbe {
        private final Clock clock;
        final AtomicInteger cancelCalls = new AtomicInteger();
        final AtomicBoolean failNext = new AtomicBoolean();

        PreviewProbeFixture(Clock clock) {
            this.clock = clock;
        }

        @Override
        public PipelinePreviewStream preview(io.tapstate.runtime.probe.PipelinePreviewRequest request) {
            boolean fail = failNext.getAndSet(false);
            Queue<PipelinePreviewEvent> events = new ArrayDeque<>();
            if (fail) {
                events.add(new PipelinePreviewEvent(request.runId(), request.candidateHash(), 0,
                        "run.failed", clock.instant(),
                        Map.of("code", "TS0140099", "reason", "Preview refused safely")));
            } else {
                events.add(new PipelinePreviewEvent(request.runId(), request.candidateHash(), 0,
                        "sample.completed", clock.instant(),
                        Map.of("sampleId", "s-mvc", "complete", true, "cacheHit", false, "rootRows", 1, "inputRows", 1)));
                events.add(new PipelinePreviewEvent(request.runId(), request.candidateHash(), 1,
                        "step.completed", clock.instant(),
                        Map.of("nodeId", "root", "inputRows", 1, "outputRows", 1, "samples", List.of(Map.of("id", 1)))));
                events.add(new PipelinePreviewEvent(request.runId(), request.candidateHash(), 2,
                        "result.completed", clock.instant(),
                        Map.of("format", "logical-json",
                                "documents", List.of(Map.of("id", 1, "status", "PAID")),
                                "logicalDocuments", List.of(Map.of("id", 1, "status", "PAID")),
                                "complete", true, "rowCount", 1, "rootRows", 1, "truncated", false)));
                events.add(new PipelinePreviewEvent(request.runId(), request.candidateHash(), 3,
                        "run.completed", clock.instant(), Map.of("rowCount", 1)));
            }
            return new PipelinePreviewStream() {
                @Override
                public PipelinePreviewEvent next() {
                    return events.poll();
                }

                @Override
                public void cancel() {
                    cancelCalls.incrementAndGet();
                }
            };
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @Import(RestApiConfiguration.class)
    @ComponentScan(
            basePackages = "io.tapstate.control.restapi",
            useDefaultFilters = false,
            includeFilters = @ComponentScan.Filter(
                    type = FilterType.REGEX,
                    pattern = ".*\\.(PipelinePreviewController|ArtifactController|SourceController|ApiExceptionHandler)$"))
    static class PreviewMvcApp {

        @Bean
        ArtifactStore artifactStore() {
            DslParser parser = new DslParser();
            Map<String, Resource> stored = new LinkedHashMap<>();
            for (String yaml : List.of(PREVIEW_SOURCE, PREVIEW_TARGET, PREVIEW_PIPELINE)) {
                Resource resource = parser.parse(yaml);
                stored.put(resource.id(), resource);
            }
            return new ArtifactStore() {
                @Override
                public ArtifactMutation create(Resource artifact) {
                    if (stored.containsKey(artifact.id())) {
                        return ArtifactMutation.ALREADY_EXISTS;
                    }
                    stored.put(artifact.id(), artifact);
                    return ArtifactMutation.CREATED;
                }

                @Override
                public ArtifactMutation replace(String id, String expectedContentHash, Resource replacement) {
                    Resource current = stored.get(id);
                    if (current == null) {
                        return ArtifactMutation.NOT_FOUND;
                    }
                    if (!CanonicalHash.of(current).equals(expectedContentHash)) {
                        return ArtifactMutation.VERSION_CONFLICT;
                    }
                    stored.put(id, replacement);
                    return ArtifactMutation.REPLACED;
                }

                @Override public void saveAll(List<Resource> resources) { resources.forEach(r -> stored.put(r.id(), r)); }
                @Override public Optional<Resource> get(String id) { return Optional.ofNullable(stored.get(id)); }
                @Override public List<Resource> list() { return List.copyOf(stored.values()); }
            };
        }

        @Bean
        SourceProjectionService sourceProjectionService(
                ApplyService apply, ArtifactQueryService queries, ArtifactMutationService mutations) {
            return new SourceProjectionService(apply, queries, mutations, new SourceRepresentation(TapstateCatalog.load()));
        }

        @Bean
        SourceSchemaQueryService sourceSchemaQueryService() {
            return Mockito.mock(SourceSchemaQueryService.class);
        }

        @Bean
        ApplyService applyService(ArtifactStore store) {
            TapstateCatalog catalog = TapstateCatalog.load();
            SchemaStore schemas = new SchemaStore() {
                @Override public void save(DiscoveredSourceModel discovered) { }
                @Override public Optional<DiscoveredSourceModel> get(String connectionId) { return Optional.empty(); }
            };
            return new ApplyService(() -> catalog, store, new AuditGate(record -> { }, Clock.systemUTC()),
                    schemas, PlanAdvisories.none(), SchemaDerivation.none());
        }

        @Bean
        ArtifactQueryService artifactQueryService(ArtifactStore store) {
            return new ArtifactQueryService(store);
        }

        @Bean
        ArtifactMutationService artifactMutationService() {
            return Mockito.mock(ArtifactMutationService.class);
        }

        @Bean
        PreviewProbeFixture previewProbeFixture() {
            return new PreviewProbeFixture(Clock.systemUTC());
        }

        @Bean
        PipelinePreviewService pipelinePreviewService(ApplyService apply, PreviewProbeFixture probe) {
            return new PipelinePreviewService(apply, probe, Clock.systemUTC());
        }
    }

    private static final String PREVIEW_SOURCE = """
            version: tapstate/v1
            kind: source
            id: input
            connector: mysql
            config: { host: preview-source.invalid, port: 3306, database: preview, username: fixture, password: fixture }
            mode: cdc
            """;

    private static final String PREVIEW_TARGET = """
            version: tapstate/v1
            kind: source
            id: target
            connector: mongodb
            config: { isUri: true, uri: "mongodb://preview-target.invalid/preview" }
            """;

    private static final String PREVIEW_PIPELINE = """
            version: tapstate/v1
            kind: pipeline
            id: preview
            source: input
            serve:
              from: /.*/
              sync:
                - id: output
                  source: target
                  write_mode: upsert
            """;
}
