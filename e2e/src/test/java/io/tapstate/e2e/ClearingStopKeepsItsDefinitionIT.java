package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxyUtil;
import ch.qos.logback.core.AppenderBase;
import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.MongoFindGate;
import io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.control.core.MonitorError;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.dsl.DslError;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.TableSnapshot;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.PipelineStateMapping;
import io.tapstate.spi.store.SrsConsumerId;
import io.tapstate.testsupport.DockerGate;
import jakarta.servlet.Filter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

class ClearingStopKeepsItsDefinitionIT {
    private static final Duration BOUND = Duration.ofSeconds(45);
    private static final Duration SNAPSHOT_OVERLAP_TIMEOUT = Duration.ofMinutes(8);
    private static final String PIPELINE = "clearing_pipeline";
    private static final String SNAPSHOT_PATH = "/api/pipelines/" + PIPELINE + "/snapshot";
    private static final String STOP_PATH = "/api/pipelines/" + PIPELINE + ":stop";
    private static final String PAUSE_PATH = "/api/pipelines/" + PIPELINE + ":pause";
    private static final String PIPELINE_FILE = PIPELINE + ".tap.yml";
    private static final String SOURCE = "clearing_source";
    private static final String SOURCE_FILE = SOURCE + ".tap.yml";
    private static final String TARGET = "clearing_target";
    private static final String REVISION_B = Workspaces.pipelineYaml(PIPELINE, SOURCE, TARGET, "orders");
    private static final String REVISION_C = REVISION_B.replace("op != 'x'", "op != 'y'");
    private static final String REVISION_D = REVISION_B.replace("op != 'x'", "op != 'z'");

    @BeforeAll static void requireDocker() {
        DockerGate.require();
    }

    @Test void snapshotDoesNotPresentAnEarlierLoadAfterAClearingStart(@TempDir Path directory) throws Exception {
        var fixture = setup(directory);
        var files = new FileEndpoints();
        var source = EndpointAddress.uri(fixture.source().toString());
        var target = EndpointAddress.uri(fixture.target().toString());
        Files.createDirectory(directory.resolve("cli-home"));
        // Allow transaction work before the gate is reached and after it is released.
        long transactionLifetimeSeconds = SNAPSHOT_OVERLAP_TIMEOUT.plusMinutes(2).toSeconds();
        try (var mongo = ClearStateCompletionInterleaving.startMongo("--setParameter",
                "transactionLifetimeLimitSeconds=" + transactionLifetimeSeconds);
                var storage = PreparedNativeStore.createOn(mongo);
                var server = InProcessServer.startPrepared(storage, List.of("--spring.main.sources=" + SnapshotCommands.class.getName()));
                var config = inspection(storage)) {
            var control = startFixture(storage, server, fixture);
            var original = Map.of("orders", new TableSnapshot(1, 1L, 100, true));
            driveUntil(server, control, "the original load to land", () -> control.snapshotTables(PIPELINE).equals(original)
                    && control.initialLoad(PIPELINE).isPresent());
            assertThat(SnapshotCommands.readWithinBudget(control, "")).contains("\"initialLoad\":");
            assertThat(SnapshotCommands.readWithinBudget(control, "?view=current")).contains("\"initialLoad\":");

            files.seed(source, "orders", List.of(Map.of("id", 4L, "seq", 4L), Map.of("id", 5L, "seq", 5L)));
            files.seed(target, "orders", List.of());
            assertSnapshotDuringClearingStart(server, config, control, directory.resolve("cli-home"), original);

            var replacement = Map.of("orders", new TableSnapshot(2, 2L, 100, true));
            driveUntil(server, control, "the replacement load to land", () -> control.snapshotTables(PIPELINE).equals(replacement));
            assertThat(files.count(target, "orders")).isEqualTo(2);
            assertThat(files.fetch(target, "orders", Map.of("id", 4L))).isPresent();
            assertThat(files.fetch(target, "orders", Map.of("id", 5L))).isPresent();

            files.seed(target, "orders", List.of());
            assertSnapshotOverlappingClearingStart(server, config, control, directory.resolve("cli-home"), replacement);
            driveUntil(server, control, "the second replacement load to land",
                    () -> files.count(target, "orders") == 2 && control.snapshotTables(PIPELINE).equals(replacement));
            assertThat(files.count(target, "orders")).isEqualTo(2);
        }
    }

    private static void assertSnapshotOverlappingClearingStart(InProcessServer server, MongoConfigurationDomain config,
            ControlPlane control, Path home, Map<String, TableSnapshot> previous) throws Exception {
        var gate = new MongoFindGate(SystemCollections.CACHE_PIPELINE_OBSERVATION.collectionName(),
                SNAPSHOT_OVERLAP_TIMEOUT);
        SnapshotCommands.NEXT_READ.set(gate);
        // The request spans two CLI processes that can each wait up to two minutes.
        var read = CompletableFuture.supplyAsync(() -> control.sourceResponse("GET",
                SNAPSHOT_PATH + "?view=current", null, null, SNAPSHOT_OVERLAP_TIMEOUT));
        try {
            assertThat(gate.awaitEntry(BOUND)).as("the current snapshot reached its CACHE find").isTrue();
            assertSnapshotDuringClearingStart(server, config, control, home, previous);
            assertThat(read).as("the current snapshot was still reading CACHE at Start admission").isNotDone();
        } finally {
            SnapshotCommands.NEXT_READ.set(null);
            gate.release();
        }
        var response = read.get(BOUND.toSeconds(), TimeUnit.SECONDS);
        assertThat(gate.timedOut()).as("the test released the CACHE find before its timeout").isFalse();
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).isEqualTo("{\"pipelineId\":\"" + PIPELINE
                + "\",\"snapshot\":{},\"snapshotView\":\"current\"}");
    }

    @Configuration(proxyBeanMethods = false)
    public static class SnapshotCommands {
        private static final AtomicReference<MongoFindGate> NEXT_READ = new AtomicReference<>();
        private static final AtomicReference<CompletableFuture<Map<String, Object>>> NEXT_COMMANDS = new AtomicReference<>();

        @Bean FilterRegistrationBean<Filter> gateSnapshotRead() {
            var registration = new FilterRegistrationBean<Filter>((request, response, chain) -> {
                var gate = "current".equals(request.getParameter("view")) ? NEXT_READ.getAndSet(null) : null;
                var commands = NEXT_COMMANDS.getAndSet(null);
                if (commands != null) {
                    try (var observation = MongoHttpDiagnosticsScope.open()) {
                        try { chain.doFilter(request, response); }
                        finally { commands.complete(observation.snapshot()); }
                    }
                } else if (gate != null) {
                    gate.doFilter(request, response, chain);
                } else {
                    chain.doFilter(request, response);
                }
            });
            registration.addUrlPatterns(SNAPSHOT_PATH);
            registration.setOrder(Integer.MIN_VALUE);
            return registration;
        }

        private static String readWithinBudget(ControlPlane control, String view) throws Exception {
            var commands = new CompletableFuture<Map<String, Object>>();
            assertThat(NEXT_COMMANDS.compareAndSet(null, commands)).isTrue();
            try {
                var response = control.sourceResponse("GET", SNAPSHOT_PATH + view, null, null);
                assertThat(response.statusCode()).isEqualTo(200);
                var receipt = commands.get(BOUND.toSeconds(), TimeUnit.SECONDS);
                assertThat(receipt).containsEntry("complete", true);
                var groups = ((List<?>) receipt.get("mongo_groups")).stream().<Map<?, ?>>map(row -> (Map<?, ?>) row).toList();
                var totals = (Map<?, ?>) receipt.get("mongo");
                assertThat(((Number) totals.get("started")).longValue())
                        .as("MongoDB commands for snapshot view '%s': %s", view, groups).isLessThanOrEqualTo(39);
                assertThat(((Number) totals.get("failures")).longValue()).isZero();
                // Two existing guards still audit the binding. The snapshot intent contributes no third audit.
                assertThat(started(groups, "find", SystemCollections.SOURCES.collectionName())).isEqualTo(2);
                assertThat(started(groups, "find", SystemCollections.PDK_NOTE_SCOPES.collectionName())).isEqualTo(2);
                assertThat(started(groups, "find", SystemCollections.PIPELINE_INTENTS.collectionName())).isOne();
                assertThat(started(groups, "commitTransaction", "-")).isEqualTo(9);
                assertThat(started(groups, "abortTransaction", "-")).isZero();
                return response.body();
            } finally {
                NEXT_COMMANDS.compareAndSet(commands, null);
            }
        }

        private static long started(List<Map<?, ?>> groups, String command, String collection) {
            return groups.stream().filter(group -> command.equals(group.get("command"))
                    && collection.equals(group.get("collection")))
                    .mapToLong(group -> ((Number) group.get("started")).longValue()).sum();
        }
    }

    private static void assertSnapshotDuringClearingStart(InProcessServer server, MongoConfigurationDomain config,
            ControlPlane control, Path home, Map<String, TableSnapshot> previous) throws Exception {
        var original = intent(config);
        var rerun = cli(server, home, "restart", "--rerun", "-y", PIPELINE);
        assertThat(rerun.exitCode()).as("%s%n%s", rerun.stdout(), rerun.stderr()).isZero();
        var clearing = intent(config);
        assertThat(clearing.scope()).isEqualTo(original.scope());
        assertThat(clearing.intentRevision()).isEqualTo(original.intentRevision() + 2);
        assertThat(clearing.desired().targetState()).isEqualTo(PipelineState.RUNNING);
        assertThat(clearing.desired().purgeState()).isTrue();
        assertThat(mapping(config).phase()).isEqualTo(PipelineStateMapping.Phase.ACTIVE);
        assertThat(control.snapshotTables(PIPELINE)).isEqualTo(previous);

        var current = cli(server, home, "snapshot", PIPELINE);
        assertThat(current.exitCode()).as("%s%n%s", current.stdout(), current.stderr()).isZero();
        assertThat(current.stdout().strip()).isEqualTo("no snapshot");
        assertThat(control.initialLoad(PIPELINE)).isEmpty();
        assertThat(SnapshotCommands.readWithinBudget(control, "")).doesNotContain("\"initialLoad\":");
        assertThat(SnapshotCommands.readWithinBudget(control, "?view=current")).doesNotContain("\"initialLoad\":");
    }

    private static CliOnce.Run cli(InProcessServer server, Path home, String... command) {
        var arguments = new java.util.ArrayList<>(List.of("-c", server.baseUrl().toString(), "-u", "e2e"));
        arguments.addAll(List.of(command));
        return CliOnce.runWithPassword("e2e-password", List.of("-Duser.home=" + home), arguments.toArray(String[]::new));
    }

    @Test void pauseAndKeepingStopKeepTheRunningRevisionAndPosition(@TempDir Path directory) throws Exception {
        var fixture = setup(directory);
        try (var mongo = ClearStateCompletionInterleaving.startMongo();
                var storage = PreparedNativeStore.createOn(mongo);
                var server = InProcessServer.startPrepared(storage);
                var config = inspection(storage);
                var srs = StoreDocuments.nativeSrsAt(storage.cacheUri())) {
            var control = startFixture(storage, server, fixture);
            Await.until("the baseline position to be durable", BOUND,
                    () -> ordersPosition(srs) >= 0, () -> String.valueOf(control.pipelineStatus(PIPELINE)));
            long baseline = ordersPosition(srs);
            var files = new FileEndpoints();
            files.insert(EndpointAddress.uri(fixture.source().toString()), "orders", List.of(Map.of("id", 2L, "seq", 2L)));
            Await.until("a CDC row to reach the target", BOUND,
                    () -> files.fetch(EndpointAddress.uri(fixture.target().toString()), "orders", Map.of("id", 2L)).isPresent(),
                    () -> String.valueOf(control.pipelineStatus(PIPELINE)));
            Await.until("the delivered CDC position to be durable", BOUND,
                    () -> ordersPosition(srs) > baseline, () -> String.valueOf(control.pipelineStatus(PIPELINE)));

            var running = intent(config);
            control.apply(fixture.withPipeline(REVISION_C));
            assertThat(control.contentHash(PIPELINE)).isNotEqualTo(running.desired().revision());
            control.lifecycle(PIPELINE, LifecycleVerb.PAUSE);
            awaitState(server, control, PipelineState.PAUSED);
            assertThat(intent(config).desired().revision()).isEqualTo(running.desired().revision());
            assertThat(intent(config).desired().assemblyRevision()).isEqualTo(running.desired().assemblyRevision());
            var pausedPosition = confirmedPosition(srs);
            assertThat(pausedPosition).isNotEmpty();

            control.stop(PIPELINE, false);
            awaitState(server, control, PipelineState.STOPPED);
            var stopped = intent(config);
            assertThat(stopped.scope()).isEqualTo(running.scope());
            assertThat(stopped.desired().revision()).isEqualTo(running.desired().revision());
            assertThat(stopped.desired().assemblyRevision()).isEqualTo(running.desired().assemblyRevision());
            assertThat(stopped.desired().purgeState()).isFalse();
            assertThat(confirmedPosition(srs)).isEqualTo(pausedPosition);
        }
    }

    @Test void acceptedClearProtectsItsDefinitionBeforeAndAfterRegistration(@TempDir Path directory) throws Exception {
        var fixture = setup(directory);
        try (var mongo = ClearStateCompletionInterleaving.startMongo("--setParameter", "enableTestCommands=1");
                var storage = PreparedNativeStore.createOn(mongo);
                var server = InProcessServer.startPrepared(storage);
                var config = inspection(storage)) {
            var control = startFixture(storage, server, fixture);
            var clear = requestClear(control, config);
            assertThat(mapping(config).phase()).isEqualTo(PipelineStateMapping.Phase.ACTIVE);
            expectConflict(control, fixture.withPipeline(REVISION_C), PIPELINE);
            expectConflict(control, fixture.withChangedSource(REVISION_B), SOURCE);
            control.apply(fixture.workspace());
            control.stop(PIPELINE, true);
            assertThat(intent(config)).isEqualTo(clear);
            assertThat(control.contentHash(PIPELINE)).isEqualTo(clear.desired().revision());
            var beforeStart = control.contentHash(PIPELINE);
            carryWhileRebuilding(control, server, config, storage, fixture, clear);
            var completed = awaitSuccessor(server, config, clear);
            awaitState(server, control, PipelineState.RUNNING);
            assertThat(intent(config).desired().revision()).isEqualTo(beforeStart);
            assertThat(mapping(config)).isEqualTo(completed);
            control.apply(fixture.withChangedSource(REVISION_C));
            assertThat(control.contentHash(PIPELINE)).isNotEqualTo(beforeStart);
        }
    }

    @Test void aClearRefusesAWrongKindDependencyUntilItIsRestored(@TempDir Path directory) throws Exception {
        var fixture = setup(directory);
        String viewId = "clearing_view";
        String viewFile = viewId + ".tap.yml";
        String view = """
                version: tapstate/v1
                kind: view
                id: clearing_view
                primary_key: id
                """;
        var workspace = fixture.withPipeline(REVISION_B + "view: { use: clearing_view, from: clearing_pipeline_step }\n");
        workspace.put(viewFile, view);
        StopCommands.RECEIPTS.clear();
        try (var mongo = ClearStateCompletionInterleaving.startMongo();
                var storage = PreparedNativeStore.createOn(mongo);
                var server = InProcessServer.startPrepared(storage, List.of("--spring.main.sources=" + StopCommands.class.getName()));
                var config = inspection(storage);
                var client = MongoClients.create(storage.configurationUri())) {
            var database = client.getDatabase(storage.configurationDatabase());
            var views = SystemCollections.VIEW_DEFINITIONS.on(database);
            var transforms = SystemCollections.TRANSFORM_DEFINITIONS.on(database);
            var key = new Document("_id", viewId);
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("mongodb", ConnectorJars.managedMongoBytes());
            startFixture(server, fixture, workspace, control);
            var running = intent(config);
            var active = mapping(config);
            String viewHash = control.contentHash(viewId);
            control.apply(Map.of(viewFile, """
                    version: tapstate/v1
                    kind: transform
                    id: clearing_view
                    type: map
                    fields: { id: false }
                    """));
            var replacement = control.artifact(viewId).orElseThrow();
            assertThat(replacement.kind()).isEqualTo("transform");
            assertThat(replacement.contentHash()).isNotEqualTo(viewHash);
            assertThat(control.contentHash(PIPELINE)).isEqualTo(running.desired().revision());
            long revision = config.configurationRevision();

            var response = control.sourceResponse("POST", STOP_PATH, Map.of("purgeState", true), null);
            var refusal = ControlPlane.interpretRefusal(response.statusCode(), response.body(), "clearing " + PIPELINE);
            assertThat(refusal.status()).isEqualTo(400);
            assertThat(refusal.code()).isEqualTo(DslError.MISSING_REFERENCE.code());
            assertThat(refusal.params()).containsEntry("ref", viewId).containsEntry("path", PIPELINE + ".view");
            assertThat(intent(config)).isEqualTo(running);
            assertThat(mapping(config)).isEqualTo(active);
            assertThat(config.configurationRevision()).isEqualTo(revision);
            StopCommands.requireBudget("abortTransaction", 2);

            var wrongKind = transforms.find(key).first();
            assertThat(wrongKind).isNotNull();
            control.apply(Map.of(viewFile, view));
            assertThat(control.contentHash(viewId)).isEqualTo(viewHash);
            var clear = requestClear(control, config);
            StopCommands.requireBudget("commitTransaction", 3);

            // An older writer could leave an accepted clear with this wrong-kind dependency.
            assertThat(views.deleteOne(key).getDeletedCount()).isOne();
            transforms.insertOne(wrongKind);
            assertThat(server.publishObservationsOnce()).isEqualTo(1);
            assertThat(mapping(config)).isEqualTo(active);
            assertThat(intent(config)).isEqualTo(clear);

            control.apply(Map.of(viewFile, view));
            assertThat(control.contentHash(viewId)).isEqualTo(viewHash);
            assertThat(intent(config)).isEqualTo(clear);
            awaitSuccessor(server, config, clear);
            awaitState(server, control, PipelineState.STOPPED);
        }
    }

    @Configuration(proxyBeanMethods = false)
    public static class StopCommands {
        private static final LinkedBlockingQueue<Map<String, Object>> RECEIPTS = new LinkedBlockingQueue<>();

        @Bean FilterRegistrationBean<Filter> observeStopCommands() {
            var registration = new FilterRegistrationBean<Filter>((request, response, chain) -> {
                try (var observation = MongoHttpDiagnosticsScope.open()) {
                    try { chain.doFilter(request, response); }
                    finally { RECEIPTS.add(observation.snapshot()); }
                }
            });
            registration.addUrlPatterns(STOP_PATH);
            registration.setOrder(Integer.MIN_VALUE);
            return registration;
        }

        private static void requireBudget(String completion, long maxViewReads) throws InterruptedException {
            var receipt = RECEIPTS.poll(5, TimeUnit.SECONDS);
            assertThat(receipt).containsEntry("complete", true);
            var groups = ((List<?>) receipt.get("mongo_groups")).stream().<Map<?, ?>>map(row -> (Map<?, ?>) row).toList();
            assertThat(groups).anySatisfy(group -> assertThat(group.get("command")).isEqualTo(completion));
            // The request also resolves the pipeline id and checks the active binding on success.
            String views = SystemCollections.VIEW_DEFINITIONS.collectionName();
            long reads = groups.stream().filter(group -> views.equals(group.get("collection"))
                    && "find".equals(group.get("command")))
                    .mapToLong(group -> ((Number) group.get("started")).longValue()).sum();
            assertThat(reads).as("View lookups for %s in %s", completion, groups).isBetween(1L, maxViewReads);
        }
    }

    private static void carryWhileRebuilding(ControlPlane control, InProcessServer server,
            MongoConfigurationDomain config, PreparedNativeStore storage, Fixture fixture,
            PipelineIntentSnapshot clear) throws Exception {
        try (var client = MongoClients.create(storage.cacheUri())) {
            var admin = client.getDatabase("admin");
            String failPoint = "hangDuringBatchUpdate";
            String cleanup = storage.cacheDatabase() + "." + SystemCollections.CACHE_OPERATOR_CLEANUP.collectionName();
            long entered = admin.runCommand(new Document("configureFailPoint", failPoint)
                            .append("mode", "alwaysOn").append("data", new Document("nss", cleanup)))
                    .get("count", Number.class).longValue();
            CompletableFuture<Void> convergence = null;
            try {
                control.startAnswering(PIPELINE, "target-not-empty", "keep");
                convergence = CompletableFuture.runAsync(() -> assertThat(server.publishObservationsOnce()).isEqualTo(1));
                admin.runCommand(new Document("waitForFailPoint", failPoint)
                        .append("timesEntered", entered + 1).append("maxTimeMS", BOUND.toMillis()));
                var pending = mapping(config);
                var carried = intent(config);
                assertThat(pending.phase()).isEqualTo(PipelineStateMapping.Phase.REBUILDING);
                assertThat(pending.stateGeneration()).isEqualTo(clear.scope().stateGeneration());
                assertThat(carried.desired().revision()).isEqualTo(clear.desired().revision());
                assertThat(carried.desired().targetState()).isEqualTo(PipelineState.RUNNING);
                assertThat(carried.desired().purgeState()).isTrue();
                var snapshot = control.sourceResponse("GET", "/api/pipelines/" + PIPELINE + "/snapshot?view=current",
                        null, null);
                assertThat(snapshot.statusCode()).isEqualTo(404);
                assertThat(((Map<?, ?>) JsonReader.parse(snapshot.body())).get("code"))
                        .isEqualTo(MonitorError.NO_OBSERVATION.code());
                expectConflict(control, fixture.withPipeline(REVISION_C), PIPELINE);
                expectConflict(control, fixture.withChangedSource(REVISION_B), SOURCE);
                var lateStart = control.startExpectingRefusal(PIPELINE);
                assertThat(lateStart.status()).isEqualTo(409);
                assertThat(lateStart.code()).isEqualTo(IoError.CLEARING_PIPELINE_INPUT_CONFLICT.code());
                assertThat(mapping(config)).isEqualTo(pending);
                assertThat(intent(config)).isEqualTo(carried);
            } finally {
                admin.runCommand(new Document("configureFailPoint", failPoint).append("mode", "off"));
                if (convergence != null) convergence.get(BOUND.toSeconds(), TimeUnit.SECONDS);
            }
        }
    }

    @Test void aLegacyDriftedClearCannotResumeWithoutProvenDependencies(@TempDir Path directory) throws Exception {
        var fixture = setup(directory);
        try (var mongo = ClearStateCompletionInterleaving.startMongo();
                var storage = PreparedNativeStore.createOn(mongo).retainingConnectorDirectory();
                var config = inspection(storage);
                var client = MongoClients.create(storage.configurationUri())) {
            var artifacts = SystemCollections.PIPELINES.on(client.getDatabase(storage.configurationDatabase()));
            var key = new Document("_id", PIPELINE);
            PipelineIntentSnapshot clear;
            try (var server = InProcessServer.startPrepared(storage)) {
                var control = startFixture(storage, server, fixture);
                control.apply(fixture.withPipeline(REVISION_C));
                Document publishedC = artifacts.find(key).first();
                assertThat(publishedC).isNotNull();
                control.apply(fixture.workspace());
                clear = requestClear(control, config);
                // Reproduce the stored rows left by a release that allowed this write after Stop.
                assertThat(artifacts.replaceOne(new Document("_id", PIPELINE)
                        .append("contentHash", clear.desired().revision()), publishedC).getModifiedCount()).isEqualTo(1);
            }

            try (var server = InProcessServer.startPrepared(storage)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                String driftedHash = control.contentHash(PIPELINE);
                assertThat(driftedHash).isNotEqualTo(clear.desired().revision());
                expectConflict(control, fixture.withPipeline(REVISION_D), PIPELINE);
                control.apply(fixture.withChangedSource(REVISION_C));
                var refusal = control.applyExpectingRefusal(fixture.withChangedSource(REVISION_B));
                assertThat(refusal.status()).isEqualTo(409);
                assertThat(refusal.code()).isEqualTo(IoError.PIPELINE_CLEAR_UNPROVEN.code());
                assertThat(refusal.params()).containsEntry("pipeline", PIPELINE);
                assertThat(intent(config)).isEqualTo(clear);
                assertThat(control.contentHash(PIPELINE)).isEqualTo(driftedHash);
                assertThat(mapping(config).stateGeneration()).isEqualTo(clear.scope().stateGeneration());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void anApplyAfterCompletionConflictsOnlyWithTheCarriedStart(boolean sourceOnly, @TempDir Path directory)
            throws Exception {
        var fixture = setup(directory);
        try (var mongo = ClearStateCompletionInterleaving.startMongo();
                var storage = PreparedNativeStore.createOn(mongo);
                var server = InProcessServer.startPrepared(storage);
                var config = inspection(storage)) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            String root = sourceOnly ? REVISION_B.replace("source: " + SOURCE,
                    "source: [{ id: " + SOURCE + ", srs: false }]") : REVISION_B;
            var original = fixture.withPipeline(root);
            startFixture(server, fixture, original, control);
            String resource = sourceOnly ? SOURCE : PIPELINE;
            String revisionB = control.contentHash(resource);
            var edited = sourceOnly
                    ? Map.of(SOURCE_FILE, Workspaces.cdcSourceYaml(SOURCE, fixture.source().resolve(".")))
                    : fixture.withPipeline(REVISION_C);
            var clear = requestClear(control, config);
            var clearAtBarrier = new AtomicReference<PipelineStateMapping>();
            var intentAtBarrier = new AtomicReference<PipelineIntentSnapshot>();
            var revisionC = new AtomicReference<String>();
            try (var barrier = server.beforeStartingJob(PIPELINE, () -> {
                assertThat(completed(config, clear)).as("the clear must commit before the carried Start").isTrue();
                clearAtBarrier.set(mapping(config));
                var successor = intent(config);
                assertThat(successor.desired().targetState()).isEqualTo(PipelineState.RUNNING);
                assertThat(successor.desired().revision()).isEqualTo(clear.desired().revision());
                intentAtBarrier.set(successor);
                control.apply(edited);
                revisionC.set(control.contentHash(resource));
                assertThat(revisionC.get()).isNotEqualTo(revisionB);
                if (sourceOnly) assertThat(control.contentHash(PIPELINE)).isEqualTo(clear.desired().revision());
            })) {
                control.startAnswering(PIPELINE, "target-not-empty", "keep");
                String conflict = IoError.CLEARED_PIPELINE_START_VERSION_CONFLICT.code();
                driveUntil(server, control, "version conflict for the carried Start",
                        () -> control.state(PIPELINE).filter(PipelineState.FAILED::equals).isPresent());
                assertThat(control.failureCode(PIPELINE)).contains(conflict);
                assertThat(control.failure(PIPELINE).orElseThrow().params())
                        .containsEntry("pipeline", PIPELINE)
                        .containsEntry("requested", revisionB)
                        .containsEntry("latest", revisionC.get());
                assertThat(control.state(PIPELINE)).contains(PipelineState.FAILED);
                assertThat(mapping(config)).isEqualTo(clearAtBarrier.get());
                assertThat(intent(config)).isEqualTo(intentAtBarrier.get());
            }
            if (sourceOnly) control.apply(original);
            control.stop(PIPELINE, false);
            awaitState(server, control, PipelineState.STOPPED);
            control.startAnswering(PIPELINE, "target-not-empty", "keep");
            awaitState(server, control, PipelineState.RUNNING);
            assertThat(mapping(config)).isEqualTo(clearAtBarrier.get());
            assertThat(intent(config).desired().revision()).isEqualTo(control.contentHash(PIPELINE));
        }
    }

    @Test void clearingStopCompletesAfterDeleteRecreateAndRejectsKeepingStopWhileRebuilding(@TempDir Path directory)
            throws Exception {
        var fixture = setup(directory);
        try (var mongo = ClearStateCompletionInterleaving.startMongo("--setParameter", "enableTestCommands=1");
                var storage = PreparedNativeStore.createOn(mongo);
                var server = InProcessServer.startPrepared(storage);
                var config = inspection(storage)) {
            var control = startFixture(storage, server, fixture);
            // Generation 1 -> 2: first clearing stop writes pipelineRebuild onto workload_claims.
            var firstClear = requestClear(control, config);
            awaitSuccessor(server, config, firstClear);
            awaitState(server, control, PipelineState.STOPPED);

            // Delete generation 2 and recreate with the same pipeline ID (generation 3).
            control.deleteArtifact(PIPELINE, control.contentHash(PIPELINE));
            control.apply(fixture.workspace());
            control.startAnswering(PIPELINE, "target-not-empty", "keep");
            awaitState(server, control, PipelineState.RUNNING);

            // Request a clearing stop on generation 3 and fail the first CACHE prepare after CONFIG enters REBUILDING.
            var secondClear = requestClear(control, config);
            try (var client = MongoClients.create(storage.cacheUri())) {
                var admin = client.getDatabase("admin");
                String failPoint = "failCommand";
                String cleanup = storage.cacheDatabase() + "." + SystemCollections.CACHE_OPERATOR_CLEANUP.collectionName();
                long entered = admin.runCommand(new Document("configureFailPoint", failPoint)
                                .append("mode", new Document("times", 1))
                                .append("data", new Document("failCommands", List.of("update"))
                                        .append("namespace", cleanup)
                                        .append("errorCode", 2)))
                        .get("count", Number.class).longValue();
                try {
                    assertThat(server.publishObservationsOnce()).isEqualTo(1);
                    admin.runCommand(new Document("waitForFailPoint", failPoint)
                            .append("timesEntered", entered + 1).append("maxTimeMS", BOUND.toMillis()));
                    Await.until("CONFIG generation to stay in REBUILDING after interrupted prepare", BOUND,
                            () -> mapping(config).phase() == PipelineStateMapping.Phase.REBUILDING,
                            () -> String.valueOf(mapping(config)));

                    var keepStop = control.sourceResponse("POST", STOP_PATH, Map.of("purgeState", false), null);
                    var refusal = ControlPlane.interpretRefusal(keepStop.statusCode(), keepStop.body(), "keeping stop");
                    assertThat(refusal.status()).isEqualTo(409);
                    assertThat(refusal.code()).isEqualTo(IoError.CLEARING_PIPELINE_INPUT_CONFLICT.code());
                    assertThat(refusal.params()).containsEntry("pipeline", PIPELINE).containsEntry("id", PIPELINE);

                    var pause = control.sourceResponse("POST", PAUSE_PATH, Map.of(), null);
                    var pauseRefusal = ControlPlane.interpretRefusal(pause.statusCode(), pause.body(), "pause");
                    assertThat(pauseRefusal.status()).isEqualTo(409);
                    assertThat(pauseRefusal.code()).isEqualTo(IoError.CLEARING_PIPELINE_INPUT_CONFLICT.code());
                    assertThat(pauseRefusal.params()).containsEntry("pipeline", PIPELINE).containsEntry("id", PIPELINE);

                    var repeatClear = control.sourceResponse("POST", STOP_PATH, Map.of("purgeState", true), null);
                    assertThat(repeatClear.statusCode()).isEqualTo(200);
                } finally {
                    admin.runCommand(new Document("configureFailPoint", failPoint).append("mode", "off"));
                }
            }

            // A subsequent stop convergence tick must resume the interrupted REBUILDING operation to generation 4.
            var gen4 = awaitSuccessor(server, config, secondClear);
            assertThat(gen4.stateGeneration()).isEqualTo(secondClear.scope().stateGeneration() + 1);
            awaitState(server, control, PipelineState.STOPPED);
            control.deleteArtifact(PIPELINE, control.contentHash(PIPELINE));
        }
    }

    @Test void aClearingStopIgnoresAnEarlierGenerationMarkerOnANeverDeletedPipeline(@TempDir Path directory) throws Exception {
        var fixture = setup(directory);
        try (var mongo = ClearStateCompletionInterleaving.startMongo();
                var storage = PreparedNativeStore.createOn(mongo);
                var server = InProcessServer.startPrepared(storage);
                var config = inspection(storage);
                var client = MongoClients.create(storage.cacheUri())) {
            var control = startFixture(storage, server, fixture);
            var claims = client.getDatabase(storage.cacheDatabase())
                    .getCollection(SystemCollections.CACHE_WORKLOAD_CLAIMS.collectionName());
            var claim = new Document("_id.resourceType", "PIPELINE_ACTUATION").append("_id.resourceId", PIPELINE);

            // Generation 1 -> 2 leaves its completed marker on the pipeline claim.
            var firstClear = requestClear(control, config);
            awaitSuccessor(server, config, firstClear);
            awaitState(server, control, PipelineState.STOPPED);
            var earlier = claims.find(claim).first().get("pipelineRebuild", Document.class);
            assertThat(earlier).isNotNull();

            // Generation 2 -> 3 on the same, never deleted pipeline.
            control.startAnswering(PIPELINE, "target-not-empty", "keep");
            awaitState(server, control, PipelineState.RUNNING);
            var secondClear = requestClear(control, config);
            awaitSuccessor(server, config, secondClear);
            awaitState(server, control, PipelineState.STOPPED);
            assertThat(claims.find(claim).first()).doesNotContainKey("pipelineRetirement");

            // The stopped generation 3 claim still carries the marker of the earlier replacement.
            assertThat(claims.updateOne(claim, new Document("$set", new Document("pipelineRebuild", earlier)))
                    .getMatchedCount()).isEqualTo(1);
            control.startAnswering(PIPELINE, "target-not-empty", "keep");
            awaitState(server, control, PipelineState.RUNNING);
            var invalidId = "invalid-uuid-with-private-marker-value";
            var damaged = new Document(earlier).append("preparationId", invalidId);
            assertThat(claims.updateOne(claim, new Document("$set", new Document("pipelineRebuild", damaged)))
                    .getMatchedCount()).isEqualTo(1);
            var failures = new LinkedBlockingQueue<ILoggingEvent>();
            var logger = (Logger) LoggerFactory.getLogger("io.tapstate.app.ConvergenceDriver");
            AppenderBase<ILoggingEvent> observedFailures = new AppenderBase<>() {
                @Override protected void append(ILoggingEvent event) {
                    if (event.getFormattedMessage().startsWith("Reconcile pass for pipeline " + PIPELINE + " failed")
                            && event.getThrowableProxy() != null
                            && String.valueOf(event.getThrowableProxy().getMessage()).contains(IoError.DOCUMENT_UNREADABLE.code())) {
                        event.prepareForDeferredProcessing();
                        failures.offer(event);
                    }
                }
            };
            observedFailures.start();
            logger.addAppender(observedFailures);
            PipelineIntentSnapshot thirdClear;
            try {
                thirdClear = requestClear(control, config);
                driveUntil(server, control, "the malformed rebuild marker to be diagnosed", () -> !failures.isEmpty());
                var failure = failures.remove().getThrowableProxy();
                assertThat(failure.getMessage()).contains(IoError.DOCUMENT_UNREADABLE.code(), "pipeline-rebuild");
                assertThat(failure.getCause()).isNotNull();
                assertThat(failure.getCause().getClassName()).isEqualTo(IllegalArgumentException.class.getName());
                assertThat(failure.getCause().getMessage()).isEqualTo("Invalid UUID in rebuild marker field preparationId");
                assertThat(ThrowableProxyUtil.asString(failure)).doesNotContain(invalidId);
                assertThat(intent(config).scope().stateGeneration()).isEqualTo(thirdClear.scope().stateGeneration());
                assertThat(mapping(config).stateGeneration()).isEqualTo(thirdClear.scope().stateGeneration());
                Await.until("the safe refusal to reach pipeline logs", BOUND,
                        () -> {
                            var logs = control.logs(PIPELINE);
                            return logs.contains(IoError.DOCUMENT_UNREADABLE.code())
                                    && logs.contains("Invalid UUID in rebuild marker field preparationId");
                        }, () -> control.logs(PIPELINE));
                assertThat(control.logs(PIPELINE)).doesNotContain(invalidId);
            } finally {
                logger.detachAppender(observedFailures);
                observedFailures.stop();
            }
            assertThat(claims.updateOne(claim, new Document("$set", new Document("pipelineRebuild", earlier)))
                    .getMatchedCount()).isEqualTo(1);
            var gen4 = awaitSuccessor(server, config, thirdClear);
            assertThat(gen4.stateGeneration()).isEqualTo(4);
            awaitState(server, control, PipelineState.STOPPED);
            var replaced = claims.find(claim).first().get("pipelineRebuild", Document.class);
            assertThat(replaced.getString("operationId")).isEqualTo(gen4.operationId());
            assertThat(replaced.get("targetScope", Document.class).get("stateGeneration", Number.class).longValue()).isEqualTo(4L);

            // An ordinary start and clearing stop continue from the replaced marker.
            control.startAnswering(PIPELINE, "target-not-empty", "keep");
            awaitState(server, control, PipelineState.RUNNING);
            var fourthClear = requestClear(control, config);
            assertThat(awaitSuccessor(server, config, fourthClear).stateGeneration()).isEqualTo(5);
            awaitState(server, control, PipelineState.STOPPED);
            control.deleteArtifact(PIPELINE, control.contentHash(PIPELINE));
        }
    }

    private static MongoConfigurationDomain inspection(PreparedNativeStore storage) {
        return MongoConfigurationDomain.openExisting(new MongoConnectionSettings(storage.configurationUri(), null, BOUND));
    }

    private static ControlPlane startFixture(PreparedNativeStore storage, InProcessServer server, Fixture fixture) {
        var control = new ControlPlane(server.baseUrl());
        storage.loginAndAwaitBusiness(control);
        startFixture(server, fixture, fixture.workspace(), control);
        return control;
    }

    private static void startFixture(InProcessServer server, Fixture fixture, Map<String, String> workspace,
            ControlPlane control) {
        control.registerConnector(E2eConnectorJar.CONNECTOR_ID, fixture.connector());
        control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", fixture.source().toString()));
        control.apply(workspace);
        control.lifecycle(PIPELINE, LifecycleVerb.START);
        Await.until("the original pipeline to run", BOUND,
                () -> control.state(PIPELINE).filter(PipelineState.RUNNING::equals).isPresent(),
                () -> String.valueOf(control.pipelineStatus(PIPELINE)));
        assertThat(server.stopPublishingObservations()).isEqualTo(1);
    }

    private static PipelineIntentSnapshot requestClear(ControlPlane control, MongoConfigurationDomain config) {
        String published = control.contentHash(PIPELINE);
        control.stop(PIPELINE, true);
        var clear = intent(config);
        assertThat(clear.desired().revision()).isEqualTo(published);
        assertThat(clear.desired().targetState()).isEqualTo(PipelineState.STOPPED);
        assertThat(clear.desired().purgeState()).isTrue();
        return clear;
    }

    private static void expectConflict(ControlPlane control, Map<String, String> draft, String resource) {
        var refusal = control.applyExpectingRefusal(draft);
        assertThat(refusal.status()).isEqualTo(409);
        assertThat(refusal.code()).isEqualTo(IoError.CLEARING_PIPELINE_INPUT_CONFLICT.code());
        assertThat(refusal.params()).containsEntry("pipeline", PIPELINE).containsEntry("id", resource);
    }

    private static PipelineStateMapping awaitSuccessor(InProcessServer server, MongoConfigurationDomain config,
            PipelineIntentSnapshot clear) {
        Await.until("publication of the successor generation", BOUND, () -> {
            if (completed(config, clear)) return true;
            assertThat(server.publishObservationsOnce()).isEqualTo(1);
            return completed(config, clear);
        }, () -> mapping(config) + " " + intent(config));
        return mapping(config);
    }

    private static boolean completed(MongoConfigurationDomain config, PipelineIntentSnapshot clear) {
        var mapping = mapping(config);
        var successor = intent(config);
        return mapping.phase() == PipelineStateMapping.Phase.ACTIVE && mapping.operationId() != null
                && mapping.stateGeneration() == clear.scope().stateGeneration() + 1
                && successor.scope().stateGeneration() == mapping.stateGeneration() && !successor.desired().purgeState();
    }

    private static PipelineStateMapping mapping(MongoConfigurationDomain config) {
        return config.pipelineStates().read(PIPELINE).orElseThrow();
    }

    private static PipelineIntentSnapshot intent(MongoConfigurationDomain config) {
        return config.intents().load(PIPELINE).orElseThrow();
    }

    private static long ordersPosition(StoreDocuments srs) {
        return confirmedPosition(srs).stream().filter(entry -> "orders".equals(entry.getString("table")))
                .mapToLong(entry -> entry.getLong("sequence")).findFirst().orElse(-1L);
    }

    private static List<Document> confirmedPosition(StoreDocuments srs) {
        var consumer = SrsConsumerId.of(PIPELINE, SOURCE).value();
        return srs.miningChainIds().stream().map(chain -> srs.consumerOffset(chain, consumer))
                .filter(java.util.Objects::nonNull).findFirst()
                .map(row -> row.getList("ringDoneThrough", Document.class, List.of())).orElseGet(List::of);
    }

    private static void awaitState(InProcessServer server, ControlPlane control, PipelineState expected) {
        driveUntil(server, control, "state " + expected,
                () -> control.state(PIPELINE).filter(expected::equals).isPresent());
    }

    private static void driveUntil(InProcessServer server, ControlPlane control, String description,
            BooleanSupplier reached) {
        Await.until(description, BOUND, () -> {
            if (reached.getAsBoolean()) return true;
            assertThat(server.publishObservationsOnce()).isEqualTo(1);
            return reached.getAsBoolean();
        }, () -> String.valueOf(control.pipelineStatus(PIPELINE)));
    }

    private static Fixture setup(Path directory) throws Exception {
        Path source = Files.createDirectory(directory.resolve("source"));
        Path target = Files.createDirectory(directory.resolve("target"));
        new FileEndpoints().seed(EndpointAddress.uri(source.toString()), "orders", SeedRows.generated(1));
        return new Fixture(source, target, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
    }

    private record Fixture(Path source, Path target, byte[] connector) {
        Map<String, String> workspace() {
            return withPipeline(REVISION_B);
        }

        Map<String, String> withPipeline(String pipeline) {
            var files = new LinkedHashMap<String, String>();
            files.put(SOURCE_FILE, Workspaces.cdcSourceYaml(SOURCE, source));
            files.put(TARGET + ".tap.yml", Workspaces.targetYaml(TARGET, target));
            files.put(PIPELINE_FILE, pipeline);
            return files;
        }

        Map<String, String> withChangedSource(String pipeline) {
            var files = withPipeline(pipeline);
            files.computeIfPresent(SOURCE_FILE, (file, authored) -> authored + "metadata: { description: changed }\n");
            return files;
        }
    }

}
