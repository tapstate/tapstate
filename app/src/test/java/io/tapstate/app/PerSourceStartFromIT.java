package io.tapstate.app;

import com.hazelcast.config.Config;
import com.hazelcast.config.InMemoryFormat;
import com.hazelcast.config.RingbufferConfig;
import com.hazelcast.config.RingbufferStoreConfig;
import com.hazelcast.config.SerializerConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationBootstrap;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.adapters.pdk.PdkCapturePort;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.Settings;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.Srs;
import io.tapstate.core.model.TableRef;
import io.tapstate.runtime.srs.NativeSrsCaptureRunUnit;
import io.tapstate.runtime.srs.SnapshotBuffer;
import io.tapstate.runtime.srs.SrsItem;
import io.tapstate.runtime.srs.SrsItemSerializer;
import io.tapstate.runtime.srs.SrsLogRingbufferStoreFactory;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.spi.store.ClusterMembership;
import io.tapstate.spi.store.SrsLogStore;
import io.tapstate.spi.capture.CaptureBatch;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.capture.CaptureListener;
import io.tapstate.spi.capture.CapturePort;
import io.tapstate.spi.capture.CaptureStart;
import io.tapstate.spi.capture.CaptureStartedListener;
import io.tapstate.spi.capture.ConnectionReport;
import io.tapstate.spi.capture.DiscoveredSchema;
import io.tapstate.spi.capture.SnapshotPreparation;
import io.tapstate.spi.capture.SnapshotSession;
import io.tapstate.spi.capture.SourcePosition;
import io.tapstate.spi.capture.Subscription;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.DeadlineWorkloadClaimStore;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageSetupScope;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import io.tapstate.testsupport.RequiresDocker;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/**
 * Verifies per-source {@code start_from} resolution across multi-source and aliased same-source
 * pipelines over both shared SRS and direct capture paths, including snapshot-seam anchoring and
 * retained-checkpoint precedence.
 */
@RequiresDocker
class PerSourceStartFromIT {

    @Container
    private static final MongoDBContainer CONFIG = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
    @Container
    private static final MongoDBContainer CACHE = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));

    private static final Runnable ACTIVE = () -> {};
    private static final Duration TTL = Duration.ofSeconds(60);
    private static final WorkloadOwner OWNER = new WorkloadOwner("node", "boot");
    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-12-15T00:00:00Z"), ZoneOffset.UTC);

    @Test
    void sharedMultiSourceAndAliasedPipelineResolvesDistinctCursorsAndRetainedOutranksStartFrom() {
        withFixture(f -> {
            SourceResource srcA = cdcSource("src_a", "orders", "db-a", true);
            SourceResource srcB = cdcSource("src_b", "items", "db-b", true);
            f.configuration.artifacts().create(srcA);
            f.configuration.artifacts().create(srcB);

            PipelineResource seeder = new PipelineResource("seeder", null,
                    List.of(SourceRef.spec("src_a", true), SourceRef.spec("src_b", true)),
                    null, null, null,
                    new Settings(null, null, null, null, ReadMode.CDC_ONLY, "latest"), null);
            f.configuration.artifacts().create(seeder);

            PipelineIntentScope seederScope = scope(f, "seeder");
            SourceModelSnapshot seederModels = SourceModelSnapshot.capture("seeder", List.of(srcA, srcB),
                    f.cache.schemas(f.business, ACTIVE));
            f.preparer().prepare(seederScope, seederModels.preparationInputs(seederScope, seeder, seeder,
                    Map.of("src_a", srcA, "src_b", srcB)));

            var claims = f.cache.workloadClaims(f.business);
            var seederFence = WorkloadClaimFence.from(
                    claims.advanceExecution(claims.readPipeline(seederScope).orElseThrow().claim(), 1, Set.of(OWNER.nodeId()))
                            .orElseThrow());
            var srs = f.cache.srs(f.business, ACTIVE);
            HazelcastInstance member = sharedMember(srs.log());
            Map<String, RecordingPort> portsByTable = new ConcurrentHashMap<>();
            try (var authorization = ExecutionAuthorization.scoped(f.business, claims, Duration.ofSeconds(2), System::nanoTime, () -> true);
                 var runtime = new NativeSrsCaptureRunUnit(f.business, srs, member);
                 var root = coordinator(f, authorization, runtime, new SnapshotBuffer(8),
                         (fixed, config, guard, preparation, stream) -> {
                             var port = new RecordingPort(config, guard, preparation, stream);
                             for (String table : config.streams()) {
                                 portsByTable.put(table, port);
                             }
                             return port;
                         })) {
                var seedRun = root.forRun(seederScope, seederFence, new ExecutionFence(seederScope, seederFence));
                seedRun.startCapture("seeder", ReadOnlyArtifactSnapshot.capture(f.configuration.artifacts()), seederModels);

                RecordingPort portA = portsByTable.get("orders");
                RecordingPort portB = portsByTable.get("items");
                portA.listener.get().onBatch(List.of(Envelope.insert(1L, "orders", Map.of("id", 1), null)),
                        Optional.of(new SourcePosition("a-1")));
                portA.listener.get().onBatch(List.of(Envelope.insert(3L, "orders", Map.of("id", 2), null)),
                        Optional.of(new SourcePosition("a-2")));
                portB.listener.get().onBatch(List.of(Envelope.insert(1L, "items", Map.of("id", 1), null)),
                        Optional.of(new SourcePosition("b-1")));
                portB.listener.get().onBatch(List.of(Envelope.insert(3L, "items", Map.of("id", 2), null)),
                        Optional.of(new SourcePosition("b-2")));

                PipelineResource multi = new PipelineResource("multi_srs", null,
                        List.of(
                                SourceRef.of("src_a", true, Map.of(), null, null),
                                SourceRef.of("src_a", true, Map.of(), "src_a_live", "latest"),
                                SourceRef.of("src_b", true, Map.of(), null, "earliest")),
                        null, null, null,
                        new Settings(null, null, null, null, ReadMode.CDC_ONLY, Instant.ofEpochMilli(2L).toString()),
                        null);
                f.configuration.artifacts().create(multi);
                PipelineIntentScope multiScope = scope(f, "multi_srs");
                SourceModelSnapshot multiModels = SourceModelSnapshot.capture("multi_srs", List.of(srcA, srcB),
                        f.cache.schemas(f.business, ACTIVE));
                f.preparer().prepare(multiScope, multiModels.preparationInputs(multiScope, multi, multi,
                        Map.of("src_a", srcA, "src_b", srcB)));

                var original = claims.advanceExecution(claims.readPipeline(multiScope).orElseThrow().claim(), 1, Set.of(OWNER.nodeId()))
                        .orElseThrow();
                var firstFence = WorkloadClaimFence.from(original);
                var firstRun = root.forRun(multiScope, firstFence, new ExecutionFence(multiScope, firstFence));
                startSharedWithRetry(firstRun, "multi_srs", ReadOnlyArtifactSnapshot.capture(f.configuration.artifacts()), multiModels);

                var loggedA = firstRun.captureBindings().logged().get("src_a");
                var loggedAlias = firstRun.captureBindings().logged().get("src_a_live");
                var loggedB = firstRun.captureBindings().logged().get("src_b");
                long latestA = srs.log().bounds(SrsRingbuffer.ringName(loggedAlias.run().miningChainId(), "orders")).largestSequence();

                assertThat(loggedA.recoveryAfter()).containsEntry("orders", 0L);
                assertThat(loggedAlias.recoveryAfter()).containsEntry("orders", latestA);
                assertThat(loggedB.recoveryAfter()).containsEntry("items", -1L);
                firstRun.stopCapture("multi_srs", false);

                // Append newer events while stopped; a retained restart must preserve the recorded cursors
                // instead of re-resolving start_from (notably src_a_live must NOT jump past the new event).
                portA.listener.get().onBatch(List.of(Envelope.insert(5L, "orders", Map.of("id", 3), null)),
                        Optional.of(new SourcePosition("a-3")));
                portB.listener.get().onBatch(List.of(Envelope.insert(5L, "items", Map.of("id", 3), null)),
                        Optional.of(new SourcePosition("b-3")));

                var secondFence = WorkloadClaimFence.from(
                        claims.advanceExecution(original, 1, Set.of(OWNER.nodeId())).orElseThrow());
                var secondRun = root.forRun(multiScope, secondFence, new ExecutionFence(multiScope, secondFence));
                startSharedWithRetry(secondRun, "multi_srs", ReadOnlyArtifactSnapshot.capture(f.configuration.artifacts()), multiModels);

                assertThat(secondRun.captureBindings().logged().get("src_a").recoveryAfter())
                        .isEqualTo(loggedA.recoveryAfter());
                assertThat(secondRun.captureBindings().logged().get("src_a_live").recoveryAfter())
                        .isEqualTo(loggedAlias.recoveryAfter());
                assertThat(secondRun.captureBindings().logged().get("src_b").recoveryAfter())
                        .isEqualTo(loggedB.recoveryAfter());

                secondRun.stopCapture("multi_srs", false);
                seedRun.stopCapture("seeder", false);
            } finally {
                member.shutdown();
            }
        });
    }

    @Test
    void directMultiSourceAndAliasedPipelineUsesPerSourceStartFromAndSnapshotAndCdcRemainsSnapshotAnchored() {
        withFixture(f -> {
            SourceResource srcA = cdcSource("direct_a", "orders", "db-da", false);
            SourceResource srcB = cdcSource("direct_b", "items", "db-db", false);
            f.configuration.artifacts().create(srcA);
            f.configuration.artifacts().create(srcB);

            Instant pipelineTs = Instant.parse("2026-12-14T08:00:00Z");
            Instant aliasTs = Instant.parse("2026-12-14T10:00:00Z");
            PipelineResource directCdc = new PipelineResource("direct_multi_cdc", null,
                    List.of(
                            SourceRef.of("direct_a", false, Map.of(), null, "earliest"),
                            SourceRef.of("direct_a", false, Map.of(), "direct_a_alias", aliasTs.toString()),
                            SourceRef.of("direct_b", false, Map.of(), null, null)),
                    null, null, null,
                    new Settings(null, null, null, null, ReadMode.CDC_ONLY, pipelineTs.toString()),
                    null);
            f.configuration.artifacts().create(directCdc);

            PipelineIntentScope cdcScope = scope(f, "direct_multi_cdc");
            SourceModelSnapshot cdcModels = SourceModelSnapshot.capture("direct_multi_cdc", List.of(srcA, srcB),
                    f.cache.schemas(f.business, ACTIVE));
            f.preparer().prepare(cdcScope, cdcModels.preparationInputs(cdcScope, directCdc, directCdc,
                    Map.of("direct_a", srcA, "direct_b", srcB)));

            var claims = f.cache.workloadClaims(f.business);
            var original = claims.advanceExecution(claims.readPipeline(cdcScope).orElseThrow().claim(), 1, Set.of(OWNER.nodeId()))
                    .orElseThrow();
            var firstFence = WorkloadClaimFence.from(original);

            var member = mock(HazelcastInstance.class);
            var local = new ConcurrentHashMap<String, Object>();
            when(member.getUserContext()).thenReturn(local);
            Map<String, List<RecordingPort>> portsByBinding = new ConcurrentHashMap<>();
            try (var authorization = ExecutionAuthorization.scoped(f.business, claims, Duration.ofSeconds(2), System::nanoTime, () -> true);
                 var runtime = new NativeSrsCaptureRunUnit(f.business, f.cache.srs(f.business, ACTIVE), member);
                 var root = coordinator(f, authorization, runtime, new SnapshotBuffer(16),
                         (fixed, config, guard, preparation, stream) -> {
                             var port = new RecordingPort(config, guard, preparation, stream);
                             portsByBinding.computeIfAbsent(config.node().nodeId(), ignored -> new CopyOnWriteArrayList<>())
                                     .add(port);
                             return port;
                         })) {
                local.put(ExecutionAuthorization.USER_CONTEXT_KEY, authorization);
                local.put(io.tapstate.spi.store.SrsStoreViews.USER_CONTEXT_KEY, f.cache);

                var firstRun = root.forRun(cdcScope, firstFence, new ExecutionFence(cdcScope, firstFence));
                firstRun.startCapture("direct_multi_cdc", ReadOnlyArtifactSnapshot.capture(f.configuration.artifacts()), cdcModels);
                for (String binding : List.of("direct_a", "direct_a_alias", "direct_b")) {
                    await("direct start for " + binding).atMost(Duration.ofSeconds(10))
                            .until(() -> portsByBinding.containsKey(binding)
                                    && portsByBinding.get(binding).getFirst().start.get() != null);
                }

                assertThat(portsByBinding.get("direct_a").getFirst().start.get()).isEqualTo(CaptureStart.earliest());
                assertThat(portsByBinding.get("direct_a_alias").getFirst().start.get()).isEqualTo(CaptureStart.at(aliasTs));
                assertThat(portsByBinding.get("direct_b").getFirst().start.get()).isEqualTo(CaptureStart.at(pipelineTs));
                assertThat(portsByBinding.values().stream().flatMap(List::stream))
                        .noneMatch(port -> port.snapshotUsed.get());

                firstRun.stopCapture("direct_multi_cdc", false);

                // Retained restart must resume from the confirmed anchor rather than re-applying start_from.
                var secondFence = WorkloadClaimFence.from(
                        claims.advanceExecution(original, 1, Set.of(OWNER.nodeId())).orElseThrow());
                var secondRun = root.forRun(cdcScope, secondFence, new ExecutionFence(cdcScope, secondFence));
                secondRun.startCapture("direct_multi_cdc", ReadOnlyArtifactSnapshot.capture(f.configuration.artifacts()), cdcModels);
                Map<String, Instant> expectedPending = new HashMap<>();
                expectedPending.put("direct_a", null);
                expectedPending.put("direct_a_alias", aliasTs);
                expectedPending.put("direct_b", pipelineTs);
                for (String binding : List.of("direct_a", "direct_a_alias", "direct_b")) {
                    await("direct resume for " + binding).atMost(Duration.ofSeconds(10))
                            .until(() -> portsByBinding.get(binding).size() >= 2
                                    && portsByBinding.get(binding).get(1).start.get() != null);
                    assertThat(portsByBinding.get(binding).get(1).start.get())
                            .isInstanceOfSatisfying(CaptureStart.Resume.class, resumed -> {
                                assertThat(resumed.position())
                                        .isEqualTo(new SourcePosition("anchor-" + binding));
                                assertThat(resumed.pendingStartAt())
                                        .isEqualTo(expectedPending.get(binding));
                                assertThat(resumed.snapshotBoundary()).isFalse();
                            });
                }
                secondRun.stopCapture("direct_multi_cdc", false);

                // A snapshot_and_cdc pipeline remains snapshot-anchored even when start_from is authored.
                PipelineResource snapAndCdc = new PipelineResource("direct_snap_cdc", null,
                        List.of(SourceRef.of("direct_a", false, Map.of(), null, "earliest")),
                        null, null, null,
                        new Settings(null, null, null, null, ReadMode.SNAPSHOT_AND_CDC, pipelineTs.toString()),
                        null);
                f.configuration.artifacts().create(snapAndCdc);
                PipelineIntentScope snapScope = scope(f, "direct_snap_cdc");
                SourceModelSnapshot snapModels = SourceModelSnapshot.capture("direct_snap_cdc", List.of(srcA),
                        f.cache.schemas(f.business, ACTIVE));
                f.preparer().prepare(snapScope, snapModels.preparationInputs(snapScope, snapAndCdc, snapAndCdc,
                        Map.of("direct_a", srcA)));
                var snapFence = WorkloadClaimFence.from(
                        claims.advanceExecution(claims.readPipeline(snapScope).orElseThrow().claim(), 1, Set.of(OWNER.nodeId()))
                                .orElseThrow());
                var snapRun = root.forRun(snapScope, snapFence, new ExecutionFence(snapScope, snapFence));
                int priorCount = portsByBinding.get("direct_a").size();
                snapRun.startCapture("direct_snap_cdc", ReadOnlyArtifactSnapshot.capture(f.configuration.artifacts()), snapModels);
                await("snapshot_and_cdc snapshot-anchored start").atMost(Duration.ofSeconds(10))
                        .until(() -> portsByBinding.get("direct_a").size() > priorCount
                                && portsByBinding.get("direct_a").getLast().start.get() != null);
                RecordingPort snapPort = portsByBinding.get("direct_a").getLast();
                assertThat(snapPort.snapshotUsed.get()).isTrue();
                assertThat(snapPort.start.get())
                        .as("snapshot_and_cdc must resume from the snapshot seam rather than start_from")
                        .isInstanceOfSatisfying(CaptureStart.Resume.class, resumed -> {
                            assertThat(resumed.position())
                                    .isEqualTo(new SourcePosition("seam-direct_snap_cdc"));
                            assertThat(resumed.pendingStartAt()).isNull();
                        });
                snapRun.stopCapture("direct_snap_cdc", false);
            }
        });
    }

    private static void startSharedWithRetry(PipelineCaptureCoordinator run, String id,
            io.tapstate.spi.store.ArtifactStore artifacts, SourceModelSnapshot models) {
        await("shared capture readiness for " + id).pollInSameThread()
                .pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(50)).atMost(Duration.ofSeconds(5))
                .ignoreException(RingNotOpenYet.class).until(() -> {
                    run.startCapture(id, artifacts, models);
                    return true;
                });
    }

    private static ScopedPipelineCaptureCoordinator coordinator(
            Fixture f,
            ExecutionAuthorization authorization,
            NativeSrsCaptureRunUnit runtime,
            SnapshotBuffer buffer,
            ScopedPipelineCaptureCoordinator.Ports ports) {
        var properties = new ClusterProperties();
        properties.setProfile(ClusterProperties.Profile.PRODUCTION_HA);
        var gate = new ClusterMembershipGate(properties);
        gate.observeNodeSession(() -> true);
        gate.install(new ClusterMembership("cluster", 1, Set.of("node", "node-b", "fixture-third")));
        gate.canCommit(Set.of("node", "node-b"));
        var ownership = spy(new CaptureOwnership("cluster", OWNER, gate,
                new ClusterWorkloadClaims(f.cache.workloadClaims(f.business), gate), TTL));
        var provisioner = mock(ConnectorProvisioner.class, CALLS_REAL_METHODS);
        var ref = new ConnectorRef(List.of(), "not.loaded", "2.0.8", null, null, "c".repeat(64), false);
        when(provisioner.resolve("mongodb")).thenReturn(ref);
        when(provisioner.resolve("mongodb", "c".repeat(64))).thenReturn(ref);
        return new ScopedPipelineCaptureCoordinator(
                new ScopedPipelineCaptureCoordinator.Stores(f.business, f.cache, f.cache,
                        f.configuration.capturePreparations(), f.cache.capturePreparations(f.business, ACTIVE),
                        f.configuration.requiredNotes()),
                new ScopedPipelineCaptureCoordinator.Execution(() -> Optional.of(f.node), authorization, ownership,
                        Duration.ofSeconds(10), ACTIVE, CLOCK),
                runtime, buffer, provisioner, ports);
    }

    private static PipelineIntentScope scope(Fixture f, String pipelineId) {
        return new PipelineIntentScope(f.business.clusterId(), f.business.bindingVersion(),
                f.business.cacheIncarnation(), pipelineId, 1);
    }

    private static SourceResource cdcSource(String id, String table, String host, boolean shared) {
        return new SourceResource(id, null, "mongodb",
                Map.of("uri", "mongodb://" + host + ".invalid/app", "password", "test-secret"),
                SourceMode.CDC, List.of(TableRef.literal(table)),
                new Srs(id + "-chain", null, null, null, shared), null);
    }

    private static HazelcastInstance sharedMember(SrsLogStore log) {
        var config = new Config().setClusterName("per-source-start-from-" + UUID.randomUUID());
        config.setProperty("hazelcast.phone.home.enabled", "false");
        config.setProperty("hazelcast.shutdownhook.enabled", "false");
        config.setProperty("hazelcast.operation.thread.count", "2");
        config.setProperty("hazelcast.operation.generic.thread.count", "2");
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        config.getJetConfig().setEnabled(false);
        config.addRingBufferConfig(new RingbufferConfig("srs.*").setCapacity(8).setBackupCount(0)
                .setInMemoryFormat(InMemoryFormat.OBJECT)
                .setRingbufferStoreConfig(new RingbufferStoreConfig().setEnabled(true)
                        .setFactoryImplementation(new SrsLogRingbufferStoreFactory(log))));
        config.getSerializationConfig().addSerializerConfig(
                new SerializerConfig().setTypeClass(SrsItem.class).setImplementation(new SrsItemSerializer()));
        return Hazelcast.newHazelcastInstance(config);
    }

    private static void withFixture(Scenario scenario) {
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String configName = "start_cfg_" + suffix;
        String cacheName = "start_cache_" + suffix;
        try (var configClient = MongoClients.create(CONFIG.getReplicaSetUrl());
             var cacheClient = MongoClients.create(CACHE.getReplicaSetUrl())) {
            var configDb = configClient.getDatabase(configName);
            var cacheDb = cacheClient.getDatabase(cacheName);
            var settings = new MongoConnectionSettings(CONFIG.getReplicaSetUrl(configName), null, Duration.ofSeconds(5));
            var cacheConnection = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                    CACHE.getReplicaSetUrl(cacheName), cacheName, null);
            try (var configuration = MongoConfigurationBootstrap.prepare(settings, "cluster", "installation", "setup", 1);
                 var cache = MongoCacheDomain.connect(cacheConnection, Duration.ofSeconds(5), "per-source-start-from")) {
                var master = new SourceResource(StorageBinding.defaultSourceId(StorageBinding.Mode.OP), null, "mongodb",
                        Map.of("uri", "mongodb://master.invalid/master"), null, null, null, null);
                var committed = configuration.bindings().commitWithFirstCache(
                        new StorageSetupScope("cluster", "installation", "setup", 1),
                        StorageBinding.Mode.OP, cacheConnection, master);
                var business = committed.preparation().businessScope();
                cache.prepareFirstAuth(committed.firstCreation().orElseThrow());
                cache.prepareInitialBusiness(committed.preparation(), ACTIVE);
                var claims = (DeadlineWorkloadClaimStore) cache.workloadClaims(business);
                var node = WorkloadClaimFence.from(claims.acquire(
                        new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, OWNER.nodeId()),
                        OWNER, 1, TTL).claim());
                try (AutoCloseable claimDrain = () -> PipelineDirectPreparationIT.closeCacheClaims(cache, claims)) {
                    scenario.run(new Fixture(configuration, cache, business, node));
                }
            } finally {
                configDb.drop();
                cacheDb.drop();
            }
        } catch (RuntimeException | Error failure) {
            throw failure;
        } catch (Exception failure) {
            throw new AssertionError(failure);
        }
    }

    private record Fixture(MongoConfigurationDomain configuration, MongoCacheDomain cache,
            CacheBusinessScope business, WorkloadClaimFence node) {
        PipelineFirstStatePreparer preparer() {
            return new PipelineFirstStatePreparer(business, configuration.preparations(),
                    cache.pipelinePreparations(business, ACTIVE), () -> Optional.of(node), ACTIVE, CLOCK, TTL);
        }
    }

    @FunctionalInterface
    private interface Scenario {
        void run(Fixture fixture) throws Exception;
    }

    private static final class RecordingPort implements CapturePort, SnapshotSession.PreparedProvider, AutoCloseable {
        final CaptureConfig config;
        final Runnable guard;
        final PdkCapturePort.SnapshotPreparer snapshot;
        final PdkCapturePort.StreamPreparer stream;
        final AtomicReference<CaptureStartedListener> listener = new AtomicReference<>();
        final AtomicReference<CaptureStart> start = new AtomicReference<>();
        final AtomicBoolean snapshotUsed = new AtomicBoolean();

        RecordingPort(CaptureConfig config, Runnable guard, PdkCapturePort.SnapshotPreparer snapshot,
                PdkCapturePort.StreamPreparer stream) {
            this.config = config;
            this.guard = guard;
            this.snapshot = snapshot;
            this.stream = stream;
        }

        private Map<String, SourceTable> tables(CaptureConfig actual) {
            var models = new HashMap<String, SourceTable>();
            actual.streams().forEach(table -> models.put(table,
                    new SourceTable(table, List.of(new SourceField("id", "INT")), List.of("id"), List.of())));
            return models;
        }

        @Override
        public void close() {}

        @Override
        public Subscription cdc(CaptureConfig actual, CaptureStart original, CaptureListener target) {
            guard.run();
            if (stream != null) {
                stream.prepare(tables(actual));
            }
            listener.set((CaptureStartedListener) target);
            start.set(original);
            String anchor = original instanceof CaptureStart.Resume resume
                    ? resume.position().token()
                    : "anchor-" + actual.node().nodeId();
            listener.get().onStart(new SourcePosition(anchor));
            return new Subscription() {
                @Override
                public void close() {}
            };
        }

        @Override
        public SnapshotSession snapshotSession(CaptureConfig actual) {
            throw new AssertionError("unprepared snapshot");
        }

        @Override
        public SnapshotSession snapshotSession(CaptureConfig actual, SnapshotPreparation request) {
            guard.run();
            snapshotUsed.set(true);
            return new SnapshotSession() {
                boolean prepared;

                @Override
                public CaptureBatch read(String table) {
                    guard.run();
                    var seam = new SourcePosition("seam-" + actual.node().pipelineId());
                    if (!prepared && snapshot != null) {
                        snapshot.prepare(request, seam, tables(actual));
                        prepared = true;
                    }
                    var rows = List.of(Envelope.read(1L, table, Map.of("id", 1), null)).iterator();
                    return new CaptureBatch() {
                        @Override
                        public boolean hasNext() {
                            guard.run();
                            return rows.hasNext();
                        }

                        @Override
                        public Envelope next() {
                            guard.run();
                            return rows.next();
                        }

                        @Override
                        public Optional<SourcePosition> seam() {
                            return Optional.of(seam);
                        }

                        @Override
                        public void close() {}
                    };
                }
            };
        }

        @Override
        public CaptureBatch snapshot(CaptureConfig actual) {
            throw new AssertionError("unprepared snapshot");
        }

        @Override
        public ConnectionReport testConnection(CaptureConfig actual) {
            throw new AssertionError();
        }

        @Override
        public DiscoveredSchema discoverSchema(CaptureConfig actual) {
            throw new AssertionError();
        }
    }
}
