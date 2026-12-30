package io.tapstate.app;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationBootstrap;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.adapters.pdk.PdkCapturePort;
import io.tapstate.app.fixture.PreparedPinnedSnapshotSource;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.TransformBody;
import io.tapstate.runtime.engine.nest.NestTopology;
import io.tapstate.runtime.engine.nest.NestTable;
import io.tapstate.runtime.engine.nest.RootAssembly;
import io.tapstate.runtime.engine.nest.ElementRef;
import org.bson.Document;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.Srs;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.FrontierOrders;
import io.tapstate.runtime.engine.LevelBounds;
import io.tapstate.runtime.srs.NativeSrsCaptureRunUnit;
import io.tapstate.runtime.srs.SnapshotPhase;
import io.tapstate.runtime.srs.SrsRingReader;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.runtime.srs.SrsSnapshotPreparation;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.store.*;
import io.tapstate.testsupport.RequiresDocker;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;
import static org.assertj.core.api.Assertions.*;

/** Native storage and the actual isolated PDK host callback; no production connector or Jet job runs. */
@RequiresDocker
class PreparedSrsSnapshotIT {
    @Container private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
    @ParameterizedTest
    @ValueSource(ints = {7, 12})
    void twoAcknowledgementsLeaveTheOriginalWindowReadableAcrossRestart(int days) throws Exception {
        withFixture(-1L, false, null, f -> {
            var cache = f.run.cacheScope();
            var tables = Set.of("t1", "t2");
            var stores = retentionStores(f, tables);
            var ring = SrsRingbuffer.ringName(f.chain(), "t2");
            var secondary = new SourceResource("other", null, f.source.connector(), f.source.config(), f.source.mode(),
                    List.of(TableRef.literal("t2")), new Srs("chain", days == 7 ? "3d" : "12d", null, null, true), null);
            f.configuration.artifacts().create(secondary);
            var peer = f.peer(secondary);
            var consumers = stores.consumers();
            var snapshot = consumers.retentionSnapshot(f.chain()).orElseThrow();
            var primary = new ScopedPipelineCaptureCoordinator.SourceLogDemand(tables,
                    ScopedPipelineCaptureCoordinator.retentionDays(f.source));
            var other = new ScopedPipelineCaptureCoordinator.SourceLogDemand(Set.of("t2"),
                    ScopedPipelineCaptureCoordinator.retentionDays(secondary));
            var effective = ScopedPipelineCaptureCoordinator.scopedRetentionDays(
                    Map.of("source", primary, "other", other), snapshot, null).orElseThrow();
            assertThat(effective).containsEntry("t1", 7).containsEntry("t2", days);
            var now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
            var first = now.minus(Duration.ofDays(days == 7 ? 1 : 9));
            var records = List.of(
                    new SrsLogRecord("first", Op.INSERT, first.toEpochMilli(), null, Map.of("id", 41), 0, f.capture, 1),
                    new SrsLogRecord("last", Op.INSERT, now.toEpochMilli(), null, Map.of("id", 42), 0, f.capture, 1));
            stores.log().storeAll(ring, 0, records);
            for (var run : List.of(f.run, peer)) {
                var targets = run == peer ? Map.of("t2", List.of("sink")) : Map.of("t1", List.of("sink"), "t2", List.of("sink"));
                assertThat(consumers.beginWriterRun(run.context(), run.membershipRevision(), "run", targets, run.originalClaim())).isTrue();
                var ack = new ChainPosition(new SourceOrder(1, 1), "last");
                assertThat(consumers.advanceWriter(run.context(), run.membershipRevision(), "run", "t2", "sink",
                        new WriterProgress(ack.order(), ack), run.originalClaim())).isTrue();
                assertThat(consumers.progress(run.context()).orElseThrow().ringDoneThrough()).containsEntry("t2", 1L);
            }
            assertThat(stores.chains().retentionPolicy(f.chain())).isEmpty();
            stores.log().trim(ring, 1, f.capture);
            assertThat(stores.log().bounds(ring).trimmedThrough()).isEqualTo(-1);
            var policy = stores.chains().setRetentionPolicy(f.chain(), 0, effective, false, f.capture).orElseThrow();
            var member = org.mockito.Mockito.mock(com.hazelcast.core.HazelcastInstance.class);
            try (var unit = new NativeSrsCaptureRunUnit(cache, stores, member)) {
                for (int i = 0; i < 3; i++) unit.retain(cache, f.chain(), f.capture, () -> {});
            }
            try (var cold = MongoCacheDomain.connect(f.endpoint, Duration.ofSeconds(5), "cold-retention")) {
                var reopened = cold.runtimeSrs(cache, () -> {});
                try (var unit = new NativeSrsCaptureRunUnit(cache, reopened, member)) {
                    unit.retain(cache, f.chain(), f.capture, () -> {});
                }
                var log = reopened.log();
                assertThat(log.bounds(ring).trimmedThrough()).isEqualTo(-1);
                assertThat(log.readBatch(ring, 0, 2).records()).containsExactly(entry(0L, records.getFirst()), entry(1L, records.getLast()));
                log.trim(ring, 1, f.capture);
                var cutoff = first.plus(Duration.ofDays(days));
                assertThat(log.trimExpired(f.chain(), ring, "t2", policy.revision(), cutoff.minusMillis(1), f.capture)).isFalse();
                assertThat(log.bounds(ring).trimmedThrough()).isEqualTo(-1);
                assertThat(log.trimExpired(f.chain(), ring, "t2", policy.revision(), cutoff, f.capture)).isTrue();
                assertThat(log.bounds(ring).trimmedThrough()).isZero();
                assertThat(log.load(ring, 0)).isEmpty();
                assertThat(log.load(ring, 1)).contains(records.getLast());
            }
        });
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void onlyCompletedExpiryTurnsEnterTheIdleInterval(boolean stale) throws Exception {
        withFixture(f -> {
            var cache = f.run.cacheScope();
            var stores = retentionStores(f, Set.of("t1", "t2"));
            var ring = SrsRingbuffer.ringName(f.chain(), "t2");
            var policy = stores.chains().setRetentionPolicy(f.chain(), 0, Map.of("t2", 1), false, f.capture).orElseThrow();
            var planned = stores.consumers().retentionSnapshot(f.chain()).orElseThrow();
            var now = Instant.now();
            var old = new SrsLogRecord("old", Op.INSERT, now.minus(Duration.ofDays(2)).toEpochMilli(),
                    null, Map.of("id", 1), 0, f.capture, 1);
            var fresh = new SrsLogRecord("fresh", Op.INSERT, now.toEpochMilli(), null, Map.of("id", 2), 0, f.capture, 1);
            stores.log().storeAll(ring, 0, List.of(old, fresh, old));
            if (stale) stores.chains().setRetentionPolicy(f.chain(), policy.revision(),
                    Map.of("t2", 3), false, f.capture).orElseThrow();
            try (var unit = new NativeSrsCaptureRunUnit(cache, stores, org.mockito.Mockito.mock(com.hazelcast.core.HazelcastInstance.class))) {
                unit.retain(cache, f.chain(), f.capture, () -> {}, planned);
                assertThat(stores.log().bounds(ring).trimmedThrough()).isEqualTo(stale ? -1L : 0L);
                assertThat(stores.log().readBatch(ring, 1, 2).records()).containsExactly(entry(1L, fresh), entry(2L, old));
                if (stale) assertThat(unit.expiryDelayNanos(cache, f.chain(), policy)).isZero();
                else assertThat(unit.expiryDelayNanos(cache, f.chain(), policy)).isPositive();
            }
        });
    }

    @Test void aSmallRingExpiresBeforeTheLargeRingDrainsAndCleanupResumesAfterRestart() throws Exception {
        withFixture(f -> {
            var cache = f.run.cacheScope();
            var stores = retentionStores(f, Set.of("t1", "t2"));
            var large = SrsRingbuffer.ringName(f.chain(), "t1");
            var small = SrsRingbuffer.ringName(f.chain(), "t2");
            stores.consumers().detach(f.run.context(), f.run.membershipRevision(), f.run.originalClaim()).orElseThrow();
            var policy = stores.chains().setRetentionPolicy(f.chain(), 0, Map.of("t1", 1, "t2", 1), false, f.capture).orElseThrow();
            var log = stores.log();
            var now = Instant.now();
            var old = new SrsLogRecord("old", Op.INSERT, now.minus(Duration.ofDays(2)).toEpochMilli(),
                    null, Map.of("id", 1), 0, f.capture, 1);
            var fresh = new SrsLogRecord("fresh", Op.INSERT, now.toEpochMilli(), null, Map.of("id", 2), 0, f.capture, 1);
            int count = 4608;
            log.storeAll(large, 0, Collections.nCopies(count, old));
            log.storeAll(small, 0, List.of(old, fresh, old));
            var member = org.mockito.Mockito.mock(com.hazelcast.core.HazelcastInstance.class);
            try (var unit = new NativeSrsCaptureRunUnit(cache, stores, member)) {
                unit.retain(cache, f.chain(), f.capture, () -> {});
                assertThat(log.bounds(large).trimmedThrough()).isBetween(0L, 2047L);
                if (log.bounds(small).trimmedThrough() < 0) unit.retain(cache, f.chain(), f.capture, () -> {});
                assertThat(log.bounds(small).trimmedThrough()).isZero();
                assertThat(log.readBatch(small, 1, 2).records()).containsExactly(entry(1L, fresh), entry(2L, old));
                assertThat(unit.expiryDelayNanos(cache, f.chain(), policy)).isZero();
            }
            long boundary = log.bounds(large).trimmedThrough();
            assertThat(boundary).isLessThan(count - 1L);
            try (var cold = MongoCacheDomain.connect(f.endpoint, Duration.ofSeconds(5), "cold-expiry")) {
                var reopened = cold.runtimeSrs(cache, () -> {});
                var after = reopened.log();
                assertThat(after.bounds(large).trimmedThrough()).isEqualTo(boundary);
                assertThat(after.load(large, boundary)).isEmpty();
                assertThat(after.load(large, boundary + 1)).contains(old);
                var extended = reopened.chains().setRetentionPolicy(f.chain(), policy.revision(),
                        Map.of("t1", 3, "t2", 1), false, f.capture).orElseThrow();
                try (var unit = new NativeSrsCaptureRunUnit(cache, reopened, member)) {
                    unit.retain(cache, f.chain(), f.capture, () -> {});
                    assertThat(after.bounds(large).trimmedThrough()).isEqualTo(boundary);
                    var reduced = reopened.chains().setRetentionPolicy(f.chain(), extended.revision(),
                            policy.daysByTable(), false, f.capture).orElseThrow();
                    for (int i = 0; i < 12 && unit.expiryDelayNanos(cache, f.chain(), reduced) == 0; i++) {
                        unit.retain(cache, f.chain(), f.capture, () -> {});
                    }
                    assertThat(unit.expiryDelayNanos(cache, f.chain(), reduced)).isPositive();
                    assertThat(after.bounds(large).trimmedThrough()).isEqualTo(count - 1L);
                    assertThat(after.load(large, count - 1L)).isEmpty();
                    assertThat(after.bounds(small).trimmedThrough()).isZero();
                }
            }
        });
    }

    private static SrsStores retentionStores(Fixture f, Set<String> tables) {
        var cache = f.run.cacheScope();
        f.domain.prepareSrsLogManagement(cache, () -> {});
        var stores = f.domain.runtimeSrs(cache, () -> {});
        stores.chains().requestTables(f.chain(), tables, f.capture);
        for (String table : tables) {
            var key = new SrsModelKey(f.chain(), table, cache.cacheIncarnation(), 1, 0);
            var shape = new SourceTable(table, List.of(new SourceField("id", "integer")), List.of("id"), List.of());
            stores.models().publish(new SrsModel(key, SrsRingbuffer.ringName(f.chain(), table), shape, 0), f.capture);
        }
        assertThat(stores.chains().publishServingTables(f.chain(), 1, tables, f.capture)).isTrue();
        return stores;
    }

    @Test void replicaJoinHoldsItsSnapshotUntilTargetAndPrivateReceiptsAndSettlesAbsentFacts() throws Exception {
        withFixture(f -> {
            var run = f.run;
            var cache = run.cacheScope();
            var keys = new LinkedHashMap<String, SrsModelKey>();
            for (String name : List.of("t1", "t2")) {
                var key = new SrsModelKey(f.chain(), name, cache.cacheIncarnation(), 1, 0);
                var table = new SourceTable(name, List.of(new SourceField("id", "integer"),
                        new SourceField("code", "integer")), List.of("id"), List.of());
                f.stores.models().publish(new SrsModel(key, SrsRingbuffer.ringName(f.chain(), name), table, 0), f.capture);
                keys.put(name, key);
            }
            var consumers = f.stores.consumers();
            var before = consumers.progress(run.context()).orElseThrow();
            assertThat(consumers.pinSnapshot(run.context(), run.membershipRevision(), before.revision(),
                    new SrsSnapshotPin(1, "snapshot-seam", keys), run.originalClaim())).isTrue();
            var pinned = consumers.progress(run.context()).orElseThrow();
            var source = new SourceResource("source", null, "fixture", Map.of(), null, null, null, null);
            var binding = new PipelineCaptureBindings.LoggedSource(run, 1, Map.of("t1", -1L, "t2", -1L));
            var inputs = Map.of("o", new JoinReplicaPreparation.Input(binding, source, "t1", "t1"),
                    "c", new JoinReplicaPreparation.Input(binding, source, "t2", "t2"));
            var capture = f.stores.chains().load(f.chain()).orElseThrow().captureId();
            var identity = NativeSrsManagement.identity(source, capture, "t2");
            var settings = org.mockito.Mockito.mock(SrsReplicaSettingsStore.class);
            var key = new SrsReplicaSettingsStore.RowKey(SrsReplicaSettingsStore.KeyKind.SELECTED, List.of("id"));
            org.mockito.Mockito.when(settings.get(identity)).thenReturn(
                    Optional.of(new SrsReplicaSettingsStore.Settings(identity, true, key, 1)));
            var id = new SrsReplicaId(cache, "source", capture, "", "", "t2");
            var controls = f.domain.srsReplicaControls(cache, () -> {});
            var reserved = controls.reserveFirst(id, 1);
            var point = new SrsTableCheckpoint(keys.get("t2"), -1);
            var building = reserved.startBuild("job", 1, point);
            assertThat(controls.replace(reserved, building)).isTrue();
            var columns = List.of(new io.tapstate.core.sql.SourceColumn("code",
                    io.tapstate.core.common.TapstateType.INT64, false));
            var plan = io.tapstate.core.sql.SqlFrontEnd.derive("SELECT o.code FROM t1 o JOIN t2 c ON o.code=c.code",
                    List.of(new io.tapstate.core.sql.SourceTable("t1", columns), new io.tapstate.core.sql.SourceTable("t2", columns)));
            var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            var authority = new io.tapstate.adapters.mongostore.JoinTargetAllocation(issuer.getPublic(), "principal");
            var target = org.mockito.Mockito.mock(io.tapstate.adapters.pdk.PdkJoinWriter.class);
            var totals = new ArrayList<Long>();
            org.mockito.Mockito.doAnswer(invocation -> {
                invocation.getArgument(3, Runnable.class).run();
                totals.add(invocation.getArgument(1, Long.class));
                return null;
            }).when(target).reconcile(org.mockito.ArgumentMatchers.anyMap(), org.mockito.ArgumentMatchers.anyLong(),
                    org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
            java.util.function.Supplier<Optional<JoinReplicaPreparation>> open = () ->
                    JoinReplicaPreparation.prepare(f.domain, settings, "join", plan, inputs, "physical", authority, (replica, chain) -> {}, () -> {});
            assertThat(open.get()).isEmpty();
            org.mockito.Mockito.when(settings.get(identity)).thenReturn(Optional.empty());
            assertThatThrownBy(open::get).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE));
            org.mockito.Mockito.when(settings.get(identity)).thenReturn(
                    Optional.of(new SrsReplicaSettingsStore.Settings(identity, true, key, 1)));
            f.database.getCollection(reserved.collection()).insertMany(List.of(
                    new org.bson.Document("_id", 1).append("code", 7),
                    new org.bson.Document("_id", 2).append("code", 7)));
            var caught = building.finishScan("job", point);
            assertThat(controls.replace(building, caught)).isTrue();
            assertThat(controls.replace(caught, caught.publishReady("job"))).isTrue();
            var preparing = open.get().orElseThrow();
            var requestStore = preparing.results();
            var challenge = requestStore.challenge();
            long expires = Instant.now().plusSeconds(120).getEpochSecond();
            var signer = java.security.Signature.getInstance("Ed25519");
            signer.initSign(issuer.getPrivate());
            var table = new io.tapstate.spi.sink.TargetTable("physical", List.of(
                    new io.tapstate.spi.sink.TargetField("code", "integer", false)));
            var config = new io.tapstate.spi.sink.SinkConfig("test", Map.of(), io.tapstate.spi.sink.WriteMode.UPSERT,
                    io.tapstate.spi.sink.DdlPolicy.IGNORE, table);
            var destination = new JoinReplicaPreparation.Target(config, table, "binding");
            var sinks = org.mockito.Mockito.mock(io.tapstate.adapters.pdk.PdkSinkPort.class);
            org.mockito.Mockito.when(sinks.openPreparedJoin(config, table, List.of())).thenReturn(target);
            var pending = requestStore.request(challenge, destination.contract(), "allocation", expires);
            signer.update(pending);
            var onBlockedRead = new AtomicReference<Runnable>();
            java.util.function.Supplier<JoinReplicaPreparation.Authorized> submitted = () ->
                    JoinReplicaPreparation.submitted(f.domain, settings, "join", plan, inputs, destination,
                            issuer.getPublic(), (replica, chain) -> {
                                assertThat(replica).isEqualTo(id);
                                assertThat(chain).isEqualTo(run.miningChainId());
                                onBlockedRead.getAndSet(null).run();
                            }, () -> {}).orElseThrow();
            assertThatThrownBy(submitted::get).isInstanceOf(TapstateException.class);
            var signature = signer.sign();
            requestStore.submit(destination.contract(), signature);
            var admission = submitted.get();
            var prepared = admission.prepared();
            var results = prepared.results();
            assertThat(results.pendingRequest().orElseThrow()).isEqualTo(pending);
            assertThat(results.challenge()).isEqualTo(challenge);
            var receipt = new io.tapstate.adapters.mongostore.JoinTargetAllocation.Receipt("allocation", expires, signature);
            var cleanup = new ArrayList<Runnable>();
            var privateState = org.mockito.Mockito.spy(new io.tapstate.runtime.engine.join.MapJoinStores());
            var load = admission.open(sinks, cleanup::add, privateState);
            assertThat(results.pendingRequest()).isEmpty();
            assertThatThrownBy(() -> preparing.open(challenge, receipt, destination, sinks, cleanup::add, privateState))
                    .isInstanceOf(TapstateException.class);
            org.mockito.Mockito.verify(sinks).openPreparedJoin(config, table, List.of());
            long scan = load.beginScan();
            var fact = Map.<String, Object>of("code", 7);
            org.mockito.Mockito.doThrow(new IllegalStateException("interrupt")).doCallRealMethod()
                    .when(privateState).putFact("41", fact);
            assertThatThrownBy(() -> load.fact("41", fact))
                    .hasMessage("interrupt");
            assertThatThrownBy(() -> results.finishScan(scan)).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> prepared.acknowledge(scan, (chain, position) -> {}))
                    .isInstanceOf(TapstateException.class);
            assertThat(consumers.progress(run.context())).contains(pinned);
            assertThat(io.tapstate.runtime.engine.join.JoinStateEncoding.decodeRow(results.recoveryInput("41")))
                    .isEqualTo(fact);
            assertThat(load.beginScan()).isGreaterThan(scan);
            assertThat(privateState.fact("41")).isEqualTo(fact);
            var ready = controls.load(id).orElseThrow();
            var concurrent = new SrsReplicaControl.Write("concurrent-write", 0);
            var writing = ready.beginWrite("job", concurrent);
            assertThat(controls.replace(ready, writing)).isTrue();
            onBlockedRead.set(() -> {
                assertThat(consumers.progress(run.context())).contains(pinned);
                assertThat(controls.replace(writing, writing.rejectWrite("job", concurrent))).isTrue();
            });
            assertThat(load.fact("41", fact)).isTrue();
            assertThat(onBlockedRead.get()).isNull();
            assertThat(load.fact("42", fact)).isTrue();
            assertThat(load.fact("43", Map.of("code", 99))).isTrue();
            var reverse = prepared.matches().references(Map.of("code", 7.0), true).get("c");
            var miss = prepared.matches().references(Map.of("code", 99L), true).get("c");
            assertThat(privateState.indexPage("c", reverse, 0)).containsExactly("41", "42");
            assertThat(privateState.indexPage("c", miss, 0)).containsExactly("43");
            long next = results.startScan().scan();
            assertThat(load.fact("42", fact)).isTrue();
            load.covered(next);
            assertThat(privateState.fact("41")).isNull();
            assertThat(privateState.fact("43")).isNull();
            assertThat(privateState.fact("42")).isEqualTo(fact);
            assertThat(privateState.indexPage("c", reverse, 0)).containsExactly("42");
            assertThat(privateState.indexPage("c", miss, 0)).isEmpty();
            assertThat(totals).containsExactly(2L, 2L, 2L, 4L, 4L, 2L);
            assertThat(consumers.progress(run.context())).contains(pinned);
            var runId = "join-load";
            assertThat(consumers.beginWriterRun(run.context(), run.membershipRevision(), runId,
                    Map.of("t1", List.of("writer"), "t2", List.of("writer")), run.originalClaim())).isTrue();
            var ack = new io.tapstate.runtime.engine.SinkAck() {
                @Override public void advance(String chainName, ChainPosition position) {
                    throw new AssertionError("unexpected CDC progress");
                }

                @Override public void bounded(String stream, SourceOrder order, WorkloadClaimFence claim) {
                    assertThat(claim).isEqualTo(run.originalClaim());
                    assertThat(consumers.advanceWriter(run.context(), run.membershipRevision(), runId, stream,
                            "writer", new WriterProgress(order, null), claim)).isTrue();
                }
            };
            prepared.acknowledge(next, ack);
            assertThat(consumers.progress(run.context()).orElseThrow().cursor().snapshotCompletedTables())
                    .containsExactlyInAnyOrder("t1", "t2");
            load.close();
            assertThat(cleanup).hasSize(1);
            // Lose the first process after publishing the bound, before its cleanup can run.
            var replay = io.tapstate.adapters.mongostore.SystemCollections.CACHE_JOIN_REPLAY.on(f.database);
            assertThat(replay.countDocuments()).isPositive();
            var renewed = open.get().orElseThrow().results();
            signer.initSign(issuer.getPrivate());
            signer.update(renewed.prepare(destination.contract(), "allocation", expires));
            renewed.submit(destination.contract(), signer.sign());
            var restart = submitted.get();
            var resumedCleanup = new ArrayList<Runnable>();
            try (var resumed = restart.open(sinks, resumedCleanup::add, privateState)) {
                assertThat(resumed.beginScan()).isEqualTo(next);
                resumedCleanup.forEach(Runnable::run);
                assertThat(replay.countDocuments()).isZero();
                assertThat(restart.prepared().results().checkpoint().complete()).isTrue();
                assertThat(restart.prepared().results().reclaim()).isZero();
                assertThat(privateState.fact("42")).isEqualTo(fact);
                verifyReplayedFactChanges(restart.prepared(), resumed, privateState, totals, id,
                        f.database.getCollection(reserved.collection()));
            }
        });
    }

    private static void verifyReplayedFactChanges(JoinReplicaPreparation prepared, JoinReplicaFullLoad resumed,
            io.tapstate.runtime.engine.join.JoinStores state, List<Long> targetCounts, SrsReplicaId dimension,
            com.mongodb.client.MongoCollection<Document> replicaRows) {
        var change = new JoinReplicaChanges(prepared, resumed, state, "o", List.of("id"),
                row -> row.get("id").toString(), () -> {});
        var newRow = Map.<String, Object>of("id", 44, "code", 7, "unchanged", "kept", "scratch", "remove");
        var inserted = Envelope.insert(1L, "t1", newRow, null).withOrder(new SourceOrder(1, 0));
        change.accept(inserted);
        assertThat(state.fact("44")).isEqualTo(newRow);
        assertThat(targetCounts.getLast()).isEqualTo(4L);
        int afterInsert = targetCounts.size();
        change.accept(inserted);
        assertThat(targetCounts).hasSize(afterInsert);

        var key = Map.<String, Object>of("id", 44);
        var sparse = Envelope.update(2L, "t1", key, Map.of("id", 44, "code", 99), null)
                .withOrder(new SourceOrder(1, 1))
                .withRowDelta(new io.tapstate.core.event.RowDelta("id", List.of("code"), List.of("scratch"), false));
        change.accept(sparse);
        assertThat(state.fact("44")).containsExactlyInAnyOrderEntriesOf(
                Map.of("id", 44, "code", 99, "unchanged", "kept"));
        assertThat(targetCounts.getLast()).isEqualTo(2L);

        change.accept(Envelope.delete(3L, "t1", key, null).withOrder(new SourceOrder(1, 2)));
        assertThat(state.fact("44")).isNull();
        assertThat(state.fact("42")).containsEntry("code", 7);
        assertThat(prepared.results().openEvent()).isEmpty();
        var gap = Envelope.insert(5L, "t1", newRow, null).withOrder(new SourceOrder(1, 4));
        assertThatThrownBy(() -> change.accept(gap)).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(IoError.JOIN_TARGET_UNPROVEN));
        assertThat(state.fact("44")).isNull();
        assertThat(targetCounts.getLast()).isEqualTo(2L);
        verifyChangedDimension(change, prepared.controls(), dimension, replicaRows, targetCounts);
    }

    private static void verifyChangedDimension(JoinReplicaChanges change, SrsReplicaControlStore controls,
            SrsReplicaId dimension, com.mongodb.client.MongoCollection<Document> replicaRows, List<Long> targetCounts) {
        var ready = controls.load(dimension).orElseThrow();
        var update = new SrsReplicaControl.Write("move-join-key", 0L);
        var pending = ready.beginWrite(ready.writer(), update);
        assertThat(controls.replace(ready, pending)).isTrue();
        assertThat(replicaRows.updateOne(new Document("_id", 1),
                new Document("$set", new Document("code", 99))).getModifiedCount()).isOne();
        var applied = pending.confirmWrite(ready.writer(), update);
        assertThat(controls.replace(pending, applied)).isTrue();
        // The original event lacks the old join field. Full coverage-key replay must still retract its match.
        change.accept(Envelope.update(6L, "t2", Map.of("id", 1), Map.of("id", 1, "code", 99), null)
                .withOrder(new SourceOrder(1, 0)));
        assertThat(targetCounts.getLast()).isEqualTo(1L);

        var insert = new SrsReplicaControl.Write("join-key-returned", 1L);
        var next = applied.beginWrite(ready.writer(), insert);
        assertThat(controls.replace(applied, next)).isTrue();
        replicaRows.insertOne(new Document("_id", 3).append("code", 7));
        assertThat(controls.replace(next, next.confirmWrite(ready.writer(), insert))).isTrue();
        change.accept(Envelope.insert(7L, "t2", Map.of("id", 3, "code", 7), null)
                .withOrder(new SourceOrder(1, 1)));
        assertThat(targetCounts.getLast()).isEqualTo(2L);
    }

    @Test void aFreshArrivalReceiptSkipsItsDuplicateReadAndStillPinsBeforeRows() throws Exception {
        withFixture(f -> {
            var runtime = f.domain.runtimeSrs(f.run.cacheScope(), () -> {});
            SrsStoreViews views = (scope, guard) -> { assertThat(scope).isEqualTo(f.run.cacheScope()); guard.run(); return runtime; };
            SrsConsumerProgress observed;
            long sampleCommands;
            try (var diagnostic = io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope.open()) {
                observed = runtime.consumers().progress(f.run.context()).orElseThrow();
                sampleCommands = commands(diagnostic);
            }
            long ordinaryCommands;
            try (var diagnostic = io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope.open()) {
                var ordinary = new SrsSnapshotPreparation(views, f.run, Map.of("t1", "ring-t1", "t2", "ring-t2"), 7, () -> {});
                ordinaryCommands = commands(diagnostic);
                ordinary.close();
            }
            System.out.println("SNAPSHOT_PROGRESS_BASE ordinary=" + ordinaryCommands + " sampled_progress=" + sampleCommands);
            SrsSnapshotPreparation owner;
            long reusedCommands;
            try (var diagnostic = io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope.open()) {
                owner = sampledOwner(f, observed, views);
                reusedCommands = commands(diagnostic);
            }
            System.out.println("SNAPSHOT_PROGRESS ordinary=" + ordinaryCommands + " supplied=" + reusedCommands + " saved=" + (ordinaryCommands - reusedCommands));
            assertThat(sampleCommands).isPositive();
            assertThat(ordinaryCommands - reusedCommands).isGreaterThanOrEqualTo(2);
            var port = f.port().withSnapshotPreparation((request, seam, actual) -> {
                assertThat(f.count("reads")).isZero();
                f.publish(actual, false);
                owner.prepare(request, seam, actual);
                assertThat(f.stores.consumers().progress(f.run.context()).orElseThrow().snapshot()).isEqualTo(owner.accepted());
                f.flag("pinned").set(true);
            });
            var loaded = new ArrayList<String>();
            try (var load = SnapshotPhase.openPrepared(port, f.config(), owner)) {
                load.read(row -> { throw new AssertionError("fixture is empty"); }, loaded::add);
            }
            assertThat(loaded).containsExactly("t1", "t2");
            assertThat(f.count("earlyReads")).isZero();
            assertThat(f.count("reads")).isEqualTo(2);
        });
    }

    @Test void arrivalCannotReadWhenTheConsumerProgressHasAdvanced() throws Exception {
        assertStaleArrivalRefused("progress");
    }

    @Test void arrivalCannotPinWhenTheTableMembershipHasChanged() throws Exception {
        assertStaleArrivalRefused("membership");
    }

    @Test void arrivalCannotReadWithAnExpiredOwner() throws Exception {
        assertStaleArrivalRefused("expired");
    }

    @Test void arrivalCannotReadAfterTheOwnerHasBeenReplaced() throws Exception {
        assertStaleArrivalRefused("owner");
    }

    private void assertStaleArrivalRefused(String change) throws Exception {
        withFixture(-1L, change.equals("owner"), f -> {
            var runtime = f.domain.runtimeSrs(f.run.cacheScope(), () -> {});
            SrsStoreViews views = (scope, guard) -> { guard.run(); return runtime; };
            var observed = runtime.consumers().progress(f.run.context()).orElseThrow();
            var owner = sampledOwner(f, observed, views);
            if (change.equals("progress")) assertThat(f.stores.consumers().advanceReadSequence(f.run.context(),
                    f.run.membershipRevision(), "t1", 1, f.run.originalClaim())).isTrue();
            else if (change.equals("membership")) f.stores.consumers().attach(f.run.context(), f.run.membershipRevision(),
                    Set.of("t1", "t2"), f.run.originalClaim()).orElseThrow();
            else {
                var claims = f.domain.workloadClaims(f.run.cacheScope());
                var original = claims.read(f.run.originalClaim().key()).orElseThrow().claim();
                if (change.equals("expired")) {
                    assertThat(claims.renew(original, Duration.ofMillis(100))).isPresent();
                    long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(3);
                    while (claims.read(original.key()).orElseThrow().leased() && System.nanoTime() < deadline) Thread.sleep(10);
                    assertThat(claims.read(original.key()).orElseThrow().leased()).isFalse();
                } else {
                    assertThat(claims.release(original)).isTrue();
                    assertThat(claims.acquirePipeline(f.run.scope(), new WorkloadOwner("replacement-node", "replacement-boot"),
                            original.topologyRevision(), Duration.ofMinutes(2)).acquired()).isTrue();
                }
            }
            var port = f.port().withSnapshotPreparation((request, seam, actual) -> {
                f.publish(actual, false);
                owner.prepare(request, seam, actual);
                f.flag("pinned").set(true);
            });
            assertThatThrownBy(() -> SnapshotPhase.openPrepared(port, f.config(), owner)).isInstanceOf(TapstateException.class);
            assertThat(f.count("reads")).isZero();
            assertThat(f.count("earlyReads")).isZero();
        });
    }

    private static long commands(io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope scope) {
        return ((Number) ((Map<?, ?>) scope.snapshot().get("mongo")).get("started")).longValue();
    }

    private static SrsSnapshotPreparation sampledOwner(Fixture f, SrsConsumerProgress observed, SrsStoreViews views) throws Exception {
        var constructor = SrsSnapshotPreparation.class.getDeclaredConstructor(SrsStoreViews.class, SrsConsumerRun.class,
                Map.class, long.class, Runnable.class, SrsFreshFullPreparation.class, Instant.class, SrsConsumerProgress.class);
        constructor.setAccessible(true);
        try { return constructor.newInstance(views, f.run, Map.of("t1", "ring-t1", "t2", "ring-t2"),
                7, (Runnable) () -> {}, null, Instant.EPOCH, observed); }
        catch (java.lang.reflect.InvocationTargetException failure) {
            if (failure.getCause() instanceof RuntimeException runtime) throw runtime;
            throw failure;
        }
    }

    @Test void exactSessionModelsAndConsumerPinCommitBeforeTheConnectorReadsEitherTable() throws Exception {
        withFixture(f -> {
            var owner = f.owner(); var calls = new AtomicInteger(); var sampled = new AtomicReference<String>(); var port = f.port().withSnapshotPreparation((request,seam,actual) -> {
                calls.incrementAndGet(); sampled.set(seam.token()); assertThat(f.count("reads")).isZero(); f.publish(actual,false);
                owner.prepare(request,seam,actual);
                var pin = f.stores.consumers().progress(f.run.context()).orElseThrow().snapshot();
                assertThat(pin).isEqualTo(owner.accepted());
                f.flag("pinned").set(true);
            });
            var loaded = new ArrayList<String>();
            try (var load = SnapshotPhase.openPrepared(port,f.config(),owner)) {
                assertThat(load.tailSeam()).isEqualTo(sampled.get()); assertThat(load.read(row -> { throw new AssertionError("fixture is empty"); },loaded::add)).isZero();
            }
            assertThat(calls).hasValue(1); assertThat(loaded).containsExactly("t1","t2");
            assertThat(f.count("reads")).isEqualTo(2); assertThat(f.count("earlyReads")).isZero();
            assertThat(f.count("inits")).isOne(); assertThat(f.count("discoveries")).isOne(); assertThat(f.count("stops")).isOne();
            var progress = f.stores.consumers().progress(f.run.context()).orElseThrow();
            assertThat(progress.snapshot().models()).hasSize(2); assertThat(progress.cursor().snapshotCompletedTables()).isEmpty();
            for (var key : progress.snapshot().models().values()) {
                var model = f.stores.models().require(key); assertThat(key.modelVersion()).isZero();
                assertThat(model.table().primaryKey()).containsExactly("session_id");
                assertThat(model.table().indexes()).extracting(SourceIndex::name).containsExactly("idx_session");
            }
        });
    }
    @ParameterizedTest @ValueSource(strings={"schema","revision"})
    void aModelMismatchOrOriginalProgressConflictStopsTheConnectorBeforeItsFirstRow(String refusal) throws Exception {
        withFixture(f -> {
            var owner = f.owner();
            if (refusal.equals("revision")) assertThat(f.stores.consumers().advanceReadSequence(f.run.context(),f.run.membershipRevision(),"t1",1,f.run.originalClaim())).isTrue();
            var port = f.port().withSnapshotPreparation((request,seam,actual) -> {
                f.publish(actual,refusal.equals("schema")); owner.prepare(request,seam,actual); f.flag("pinned").set(true);
            });
            assertThatThrownBy(() -> SnapshotPhase.openPrepared(port,f.config(),owner)).isInstanceOfSatisfying(TapstateException.class,error -> assertThat(error.code()).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE));
            assertThat(f.count("reads")).isZero(); assertThat(f.count("stops")).isOne();
            assertThat(f.stores.consumers().progress(f.run.context()).orElseThrow().snapshot()).isNull();
        });
    }
    @Test void nativeProducerPublishesActualModelsBeforeWriteThroughAndKeepsQuietTableCheckpoint() throws Exception {
        withFixture(f -> {
            var member = member(f.stores.log());
            try {
                var writer = writer(f,member,1); var health = new io.tapstate.runtime.srs.CaptureHealth();
                try (var source = writer.start(f.port().withStreamPreparation(writer::prepare),f.config(),io.tapstate.spi.capture.CaptureStart.present(),health)) {
                    streamEnded(f,health);
                    var checkpoint = f.stores.chains().load(f.chain()).orElseThrow().checkpoint();
                    assertThat(checkpoint.position().token()).isNotBlank();
                    assertThat(checkpoint.tables().get("t1").sequence()).isZero();
                    assertThat(checkpoint.tables().get("t2").sequence()).isEqualTo(-1);
                    var recorded = f.stores.log().load(io.tapstate.runtime.srs.SrsRingbuffer.ringName(f.chain(),"t1"),0).orElseThrow();
                    var key = checkpoint.tables().get("t1").model();
                    var actual = f.stores.models().requireEvent(key,io.tapstate.runtime.srs.SrsRingbuffer.ringName(f.chain(),"t1"),0,recorded.captureFence());
                    assertThat(actual.table().fields()).extracting(SourceField::name).containsExactly("session_id");
                    assertThat(recorded.epoch()).isEqualTo(1); assertThat(recorded.schemaVer()).isZero();
                }
                assertThat(f.count("streams")).isOne(); assertThat(f.count("stops")).isOne();
            } finally { member.shutdown(); }
        });
    }
    @Test void nativeSnapshotPublishesAndPinsItsActualModelsBeforeCdcUsesItsOwnSessionReceipt() throws Exception {
        withFixture(f -> {
            var member = member(f.stores.log());
            try {
                var writer = writer(f,member,1);
                var pin = new SrsSnapshotPreparation(f.domain,f.run,Map.of("t1",io.tapstate.runtime.srs.SrsRingbuffer.ringName(f.chain(),"t1"),
                        "t2",io.tapstate.runtime.srs.SrsRingbuffer.ringName(f.chain(),"t2")),1,() -> {});
                var port = f.port().withSnapshotPreparation((request,seam,actual) -> {
                    writer.prepareSnapshotTables(actual); pin.prepare(request,seam,actual); f.flag("pinned").set(true);
                }).withStreamPreparation(writer::prepare);
                String seam;
                try (var load = SnapshotPhase.openPrepared(port,f.config(),pin)) {
                    seam = load.tailSeam();
                    assertThat(f.stores.consumers().progress(f.run.context()).orElseThrow().snapshot().sourcePosition()).isEqualTo(seam);
                    assertThat(load.read(row -> {throw new AssertionError("empty fixture");},table -> {})).isZero();
                }
                var health = new io.tapstate.runtime.srs.CaptureHealth();
                try (var source = writer.start(port,f.config(),io.tapstate.spi.capture.CaptureStart.resume(new io.tapstate.spi.capture.SourcePosition(seam)),health)) {
                    streamEnded(f,health);
                    assertThat(((AtomicReference<?>)f.state.get("streamOffset")).get()).isEqualTo("actual-session-seam");
                    assertThat(f.stores.chains().load(f.chain()).orElseThrow().checkpoint().tables().get("t1").sequence()).isZero();
                }
                assertThat(f.count("reads")).isEqualTo(2); assertThat(f.count("earlyReads")).isZero();
                assertThat(f.count("streams")).isOne(); assertThat(f.count("stops")).isEqualTo(2);
            } finally { member.shutdown(); }
        });
    }
    @Test void nativeProducerReopensAtOriginalSourceTokenAndKeepsOldEventModelBindings() throws Exception {
        withFixture(f -> {
            var member = member(f.stores.log());
            try {
                var first = writer(f,member,1); var health = new io.tapstate.runtime.srs.CaptureHealth();
                try (var source = first.start(f.port().withStreamPreparation(first::prepare),f.config(),io.tapstate.spi.capture.CaptureStart.present(),health)) { streamEnded(f,health); }
                var before = f.stores.chains().load(f.chain()).orElseThrow().checkpoint();
                assertThat(f.stores.chains().openEpoch(f.chain(),1,f.capture).orElseThrow()).isEqualTo(2);
                f.state.put("streamEnded",new java.util.concurrent.CountDownLatch(1));
                var second = writer(f,member,2); var nextHealth = new io.tapstate.runtime.srs.CaptureHealth();
                try (var source = second.start(f.port().withStreamPreparation(second::prepare),f.config(),io.tapstate.spi.capture.CaptureStart.resume(new io.tapstate.spi.capture.SourcePosition(before.position().token())),nextHealth)) {
                    streamEnded(f,nextHealth);
                    assertThat(((AtomicReference<?>) f.state.get("streamOffset")).get()).isEqualTo("stream-offset");
                    var after = f.stores.chains().load(f.chain()).orElseThrow().checkpoint();
                    assertThat(after.tables().get("t1").sequence()).isEqualTo(1);
                    assertThat(after.tables().get("t2").sequence()).isEqualTo(-1);
                    String ring = io.tapstate.runtime.srs.SrsRingbuffer.ringName(f.chain(),"t1");
                    var oldEvent = f.stores.log().load(ring,0).orElseThrow(); var newEvent = f.stores.log().load(ring,1).orElseThrow();
                    assertThat(oldEvent.epoch()).isEqualTo(1); assertThat(newEvent.epoch()).isEqualTo(2);
                    assertThat(f.stores.models().requireEvent(before.tables().get("t1").model(),ring,0,oldEvent.captureFence()).key().captureEpoch()).isEqualTo(1);
                    assertThat(f.stores.models().requireEvent(after.tables().get("t1").model(),ring,1,newEvent.captureFence()).ddlSequence()).isEqualTo(1);
                }
            } finally { member.shutdown(); }
        });
    }
    @Test void nativeTailReplaysFromTheLastSavedPositionThenFlushesTheNewPrefix() throws Exception {
        withFixture(f -> {
            String chain = f.chain();
            String ring = io.tapstate.runtime.srs.SrsRingbuffer.ringName(chain, "t1");
            var scope = new CacheBusinessScope(f.run.scope().clusterId(), f.run.scope().bindingVersion(), f.run.scope().cacheIncarnation());
            var firstMember = member(f.stores.log());
            String resumeAt;
            try (var unit = new io.tapstate.runtime.srs.NativeSrsCaptureRunUnit(scope, f.stores, firstMember)) {
                f.stores.chains().requestTables(chain, Set.of("t1", "t2"), f.capture);
                assertThat(f.stores.chains().publishServingTables(chain, 1, Set.of("t1", "t2"), f.capture)).isTrue();
                var opened = f.stores.chains().load(chain).orElseThrow();
                var port = f.port();
                var tail = unit.startTail(scope, opened, f.capture, f.config(), io.tapstate.spi.capture.CaptureStart.present(),
                        writer -> port.withStreamPreparation(writer::prepare), () -> {});
                streamEnded(f, tail.health());
                assertThat(f.stores.log().load(ring, 0)).isPresent();
                var saved = f.stores.chains().load(chain).orElseThrow().checkpoint();
                assertThat(saved.tables().get("t1").sequence()).isEqualTo(-1);
                resumeAt = saved.position().token();
                // Abort the original tail before its timer saves the pending source token.
                tail.close();
            } finally { firstMember.shutdown(); }

            var nextMember = member(f.stores.log());
            try (var unit = new io.tapstate.runtime.srs.NativeSrsCaptureRunUnit(scope, f.stores, nextMember)) {
                assertThat(f.stores.chains().openEpoch(chain, 1, f.capture)).hasValue(2);
                assertThat(f.stores.chains().publishServingTables(chain, 2, Set.of("t1", "t2"), f.capture)).isTrue();
                f.state.put("streamEnded", new java.util.concurrent.CountDownLatch(1));
                var opened = f.stores.chains().load(chain).orElseThrow();
                assertThat(opened.resumeToken()).isEqualTo(resumeAt);
                var start = io.tapstate.spi.capture.CaptureStart.resume(new io.tapstate.spi.capture.SourcePosition(resumeAt));
                var port = f.port();
                try (var tail = unit.startTail(scope, opened, f.capture, f.config(), start,
                        writer -> port.withStreamPreparation(writer::prepare), () -> {})) {
                    streamEnded(f, tail.health());
                    assertThat(((AtomicReference<?>) f.state.get("streamOffset")).get()).isEqualTo("actual-session-seam");
                    var first = f.stores.log().load(ring, 0).orElseThrow();
                    var replayed = f.stores.log().load(ring, 1).orElseThrow();
                    assertThat(replayed.after()).isEqualTo(first.after());
                    assertThat(replayed.epoch()).isEqualTo(2);
                    long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(15);
                    SrsCaptureCheckpoint saved;
                    do {
                        assertThat(tail.health().failure()).isEmpty();
                        saved = f.stores.chains().load(chain).orElseThrow().checkpoint();
                        if (saved.tables().get("t1").sequence() == 1) break;
                        Thread.sleep(100);
                    } while (System.nanoTime() - deadline < 0);
                    assertThat(saved.tables().get("t1").sequence()).isEqualTo(1);
                    assertThat(saved.position().token()).isEqualTo(replayed.srcToken()).isNotEqualTo(resumeAt);
                }
            } finally { nextMember.shutdown(); }
        });
    }

    @Test void expiryAfterAnotherConsumerAdvancesRefusesTheOriginalWindowWithoutRetiringEvidence() throws Exception {
        withFixture(f -> {
            var run = f.run;
            var cache = run.cacheScope();
            f.domain.prepareSrsLogManagement(cache, () -> {});
            var stores = f.domain.runtimeSrs(cache, () -> {});
            var consumers = stores.consumers();
            var table = "t2";
            var ring = SrsRingbuffer.ringName(f.chain(), table);
            var tables = Set.of("t1", table);
            var models = new LinkedHashMap<String, SrsModelKey>();
            stores.chains().requestTables(f.chain(), tables, f.capture);
            for (var name : tables) {
                var model = new SrsModelKey(f.chain(), name, cache.cacheIncarnation(), 1, 0);
                var shape = new SourceTable(name, List.of(new SourceField("id", "integer")), List.of("id"), List.of());
                stores.models().publish(new SrsModel(model, SrsRingbuffer.ringName(f.chain(), name), shape, 0), f.capture);
                models.put(name, model);
            }
            assertThat(stores.chains().publishServingTables(f.chain(), 1, tables, f.capture)).isTrue();
            assertThat(consumers.pinSnapshot(run.context(), run.membershipRevision(),
                    consumers.progress(run.context()).orElseThrow().revision(),
                    new SrsSnapshotPin(1, "seam", models), run.originalClaim())).isTrue();
            var original = consumers.progress(run.context()).orElseThrow();
            var holder = f.domain.nestFullLoad(run, "step", "t1", () -> {});
            holder.pin("capture", original, Map.of(table, new io.tapstate.adapters.mongostore.MongoNestFullLoadStore.Replica(1, 1)));
            var keys = List.of("A");
            var ordinal = holder.register("view", "id", keys);
            holder.dispatch("view", "id", keys);
            holder.targetConfirmed("view", "id", keys);
            var inventory = SystemCollections.CACHE_NEST_FULL_LOAD_PROGRESS.on(f.database);
            var batches = SystemCollections.CACHE_NEST_FULL_LOAD_REPLAY.on(f.database);
            var evidence = new Document("_id.ordinal", ordinal);
            var pending = batches.find(evidence).first();
            var before = inventory.find().first();
            assertThat(before).containsEntry("settled", 0L);
            assertThat(pending).containsEntry("state", false).containsEntry("confirmed", keys);
            var peer = f.peer();
            var now = Instant.parse("2026-12-13T08:00:00Z");
            var log = stores.log();
            log.storeAll(ring, 0, List.of(
                    new SrsLogRecord("old", Op.INSERT, now.minus(Duration.ofDays(2)).toEpochMilli(),
                            null, Map.of("id", 42), 0, f.capture, 1),
                    new SrsLogRecord("current", Op.INSERT, now.toEpochMilli(),
                            null, Map.of("id", 43), 0, f.capture, 1)));
            assertThat(consumers.beginWriterRun(peer.context(), peer.membershipRevision(), "peer-run",
                    Map.of(table, List.of("target-b")), peer.originalClaim())).isTrue();
            var ack = new io.tapstate.core.event.ChainPosition(new SourceOrder(1, 1), "current");
            assertThat(consumers.advanceWriter(peer.context(), peer.membershipRevision(), "peer-run", table, "target-b",
                    new WriterProgress(ack.order(), ack), peer.originalClaim())).isTrue();
            var peerPosition = consumers.progress(peer.context()).orElseThrow();
            assertThat(peerPosition.ringDoneThrough()).containsEntry(table, 1L);
            var policy = stores.chains().setRetentionPolicy(f.chain(), 0, Map.of("t1", 1, table, 1), false, f.capture).orElseThrow();
            log.trim(ring, 1, f.capture);
            assertThat(log.bounds(ring).trimmedThrough()).isEqualTo(-1);
            ScopedPipelineCaptureCoordinator.requireLoadWindow(log, ring, -1);
            log.trimExpired(f.chain(), ring, table, policy.revision(), now, f.capture);
            try (var cold = MongoCacheDomain.connect(f.endpoint, Duration.ofSeconds(5), "cold-nest-window")) {
                var reopened = cold.runtimeSrs(cache, () -> {});
                assertThat(reopened.log().bounds(ring).trimmedThrough()).isZero();
                assertThat(reopened.log().load(ring, 1)).isPresent();
                var through = reopened.consumers().progress(run.context()).orElseThrow().ringDoneThrough().get(table);
                assertThatThrownBy(() -> ScopedPipelineCaptureCoordinator.requireLoadWindow(reopened.log(), ring, through))
                        .isInstanceOfSatisfying(TapstateException.class, error -> {
                            assertThat(error.code()).isEqualTo(io.tapstate.runtime.srs.CaptureError.SRS_RESUME_WINDOW_EXPIRED);
                            assertThat(error.args()).containsEntry("sequence", 0L).containsEntry("trimmedThrough", 0L);
                        });
                assertThat(reopened.consumers().progress(run.context())).contains(original);
                assertThat(reopened.consumers().progress(peer.context())).contains(peerPosition);
                assertThat(inventory.find().first()).isEqualTo(before);
                assertThat(batches.find(evidence).first()).isEqualTo(pending);
            }
        });
    }

    @Test void aReadyChildAtNinetyCannotSupplyTheRootPinnedAtOneHundred() throws Exception {
        withFixture(100L, false, f -> {
            var run = f.run;
            var cache = run.cacheScope();
            var consumers = f.stores.consumers();
            var table = "t2";
            String ring = SrsRingbuffer.ringName(f.chain(), table);
            var models = new LinkedHashMap<String, SrsModelKey>();
            for (String name : List.of("t1", table)) {
                var key = new SrsModelKey(f.chain(), name, cache.cacheIncarnation(), 1, 0);
                var shape = new SourceTable(name, List.of(new SourceField("_id", "integer")), List.of("_id"), List.of());
                f.stores.models().publish(new SrsModel(key, SrsRingbuffer.ringName(f.chain(), name), shape, 0), f.capture);
                models.put(name, key);
            }
            var initial = consumers.progress(run.context()).orElseThrow();
            assertThat(initial.ringDoneThrough()).containsEntry(table, 100L);
            assertThat(consumers.pinSnapshot(run.context(), run.membershipRevision(), initial.revision(),
                    new SrsSnapshotPin(1, "seam", models), run.originalClaim())).isTrue();
            var controls = f.domain.srsReplicaControls(cache, () -> {});
            var input = new ScopedNestReplicaLookups.Input(run, "source", f.chain(), "sales", "", table,
                    initial.ringDoneThrough().get(table), 1, List.of("_id"), "_original_id");
            var id = input.id();
            var anchor = new SrsTableCheckpoint(models.get(table), 90);
            var reserved = controls.reserveFirst(id, 1);
            var build = reserved.startBuild("job", 1, anchor);
            assertThat(controls.replace(reserved, build)).isTrue();
            var rows = f.database.getCollection(reserved.collection());
            rows.createIndex(new Document("order_id", 1));
            rows.insertOne(new Document("_id", 42).append("order_id", 101).append("qty", 1));
            var chasing = build.finishScan("job", anchor);
            assertThat(controls.replace(build, chasing)).isTrue();
            var ready = chasing.publishReady("job");
            assertThat(controls.replace(chasing, ready)).isTrue();
            var log = f.stores.log();
            var updated = Map.<String, Object>of("_id", 42, "order_id", 101, "qty", 2);
            log.storeAll(ring, 91, java.util.stream.IntStream.rangeClosed(91, 100).mapToObj(seq ->
                    new SrsLogRecord("event-" + seq, seq == 95 ? Op.UPDATE : Op.INSERT, seq,
                            seq == 95 ? Map.<String, Object>of("_id", 42, "order_id", 101, "qty", 1) : null,
                            seq == 95 ? updated : Map.<String, Object>of("_id", seq, "order_id", 102, "qty", 1),
                            0, f.capture, 1)).toList());
            ScopedPipelineCaptureCoordinator.requireLoadWindow(log, ring, 100);
            var child = new Embed("t2", Map.of("order_id", "_id"), EmbedAs.ARRAY, "items", List.of("_id"), null, null, null);
            var spec = new TransformBody.Nest(null, null, new NestRoot("t1", List.of("_id"), null, null, List.of(child)));
            var tree = NestTopology.compile("pipeline", "step", spec, name -> new NestTable(name, List.of("_id")));
            String owner = tree.assembler().name();
            var selection = new ScopedNestReplicaLookups.SnapshotInput(input, 1, table, ready.generation(), 1, 16, 8192);
            var lookups = new ScopedNestReplicaLookups(Map.of(), Map.of(owner, List.of(selection)), null,
                    Map.of(owner, tree.snapshotBranches()), Map.of(owner, 1));
            var attempts = new java.util.concurrent.CountDownLatch(2);
            var observed = org.mockito.Mockito.mock(SrsReplicaControlStore.class);
            org.mockito.Mockito.when(observed.load(id)).thenAnswer(invocation -> {
                var current = controls.load(id);
                if (current.orElseThrow().acknowledgedThrough() == 90) attempts.countDown();
                return current;
            });
            var hz = member(log);
            try (var authorization = ExecutionAuthorization.scoped(cache, f.domain.workloadClaims(cache), Duration.ofSeconds(2),
                    System::nanoTime, () -> true)) {
                hz.getUserContext().put(ExecutionAuthorization.USER_CONTEXT_KEY, authorization);
                hz.getUserContext().put(SrsStoreViews.USER_CONTEXT_KEY, f.domain);
                var afterBlockedLookup = new AtomicReference<Runnable>();
                var actualRows = f.domain.srsReplicaLookup(cache, () -> {});
                var healthChecks = new java.util.concurrent.atomic.AtomicInteger();
                var pages = new java.util.concurrent.atomic.AtomicInteger();
                var failAfterPage = new AtomicReference<Runnable>();
                var lookup = org.mockito.Mockito.mock(io.tapstate.spi.store.SrsReplicaLookup.Bounded.class,
                        org.mockito.AdditionalAnswers.delegatesTo(actualRows));
                org.mockito.Mockito.doAnswer(invocation -> {
                    List<Map<String, Object>> predicates = invocation.getArgument(5);
                    assertThat(predicates).hasSizeLessThanOrEqualTo(16);
                    var result = actualRows.matching(id, ready.generation(), 1, 100, List.of("_id"), predicates);
                    if (result.isEmpty()) afterBlockedLookup.getAndSet(null).run();
                    if (pages.incrementAndGet() == 4) {
                        var fail = failAfterPage.getAndSet(null);
                        if (fail != null) fail.run();
                    }
                    return result;
                }).when(lookup).matching(org.mockito.ArgumentMatchers.eq(id), org.mockito.ArgumentMatchers.anyLong(),
                        org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyLong(),
                        org.mockito.ArgumentMatchers.anyList(), org.mockito.ArgumentMatchers.anyList());
                org.mockito.Mockito.doAnswer(invocation -> {
                    var result = ((io.tapstate.spi.store.SrsReplicaLookup.Bounded) actualRows).matchingWithin(
                            invocation.getArgument(0), invocation.getArgument(1), invocation.getArgument(2),
                            invocation.getArgument(3), invocation.getArgument(4), invocation.getArgument(5),
                            invocation.getArgument(6), invocation.getArgument(7));
                    if (result.isEmpty()) {
                        var settle = afterBlockedLookup.getAndSet(null);
                        if (settle != null) settle.run();
                    }
                    return result;
                }).when(lookup).matchingWithin(org.mockito.ArgumentMatchers.eq(id), org.mockito.ArgumentMatchers.anyLong(),
                        org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyLong(),
                        org.mockito.ArgumentMatchers.anyList(), org.mockito.ArgumentMatchers.anyList(),
                        org.mockito.ArgumentMatchers.anyInt(), org.mockito.ArgumentMatchers.anyLong());
                var terminalFailure = new AtomicReference<TapstateException>();
                hz.getUserContext().put(ScopedNestReplicaLookups.STORES, (ScopedNestReplicaLookups.OpenStores)
                        (scope, active) -> new ScopedNestReplicaLookups.Stores(observed, lookup, (replica, chain) -> {
                            assertThat(replica).isEqualTo(id);
                            assertThat(chain).isEqualTo(f.chain());
                            healthChecks.incrementAndGet();
                            var failure = terminalFailure.get();
                            if (failure != null) throw failure;
                        }));
                var reader = lookups.bindSnapshot(hz, tree.assembler());
                var root = Envelope.read(1, "t1", Map.of("_id", 101), null).withOrder(SourceOrder.snapshotRow(1));
                var read = new java.util.concurrent.FutureTask<>(() -> reader.read(List.of(root)).orElseThrow());
                Thread.ofVirtual().start(read);
                try {
                    assertThat(attempts.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                    assertThat(read.isDone()).isFalse();
                    var write = new SrsReplicaControl.Write("apply-through-100", 100);
                    var pending = ready.beginWrite("job", write);
                    assertThat(controls.replace(ready, pending)).isTrue();
                    for (long seq = 91; seq <= 100; seq++) {
                        var image = new Document(log.load(ring, seq).orElseThrow().after());
                        if (seq == 95) assertThat(rows.replaceOne(new Document("_id", 42), image).getModifiedCount()).isOne();
                        else rows.insertOne(image);
                    }
                    assertThat(read.isDone()).isFalse();
                    assertThat(controls.replace(pending, pending.confirmWrite("job", write))).isTrue();
                    var batch = read.get(10, java.util.concurrent.TimeUnit.SECONDS);
                    assertThat(batch).singleElement().satisfies(item -> assertThat(item.row().after()).isEqualTo(updated));
                    var assembly = new RootAssembly();
                    assembly.applyRoot(root.after(), SourceOrder.snapshotRow(1));
                    assembly.applyElement(new ElementRef(List.of("items"), null, List.of(42), null),
                            batch.getFirst().row().after(), SourceOrder.snapshotRow(1), batch.getFirst().row().positions());
                    assertThat(assembly.render(tree.slots())).contains(Map.of("_id", 101, "items", List.of(updated)));

                    var current = controls.load(id).orElseThrow();
                    var nextWrite = new SrsReplicaControl.Write("apply-through-101", 101);
                    var pendingLookup = current.beginWrite("job", nextWrite);
                    assertThat(controls.replace(current, pendingLookup)).isTrue();
                    var latest = Map.<String, Object>of("_id", 42, "order_id", 101, "qty", 3);
                    afterBlockedLookup.set(() -> {
                        assertThat(rows.replaceOne(new Document("_id", 42), new Document(latest)).getModifiedCount()).isOne();
                        assertThat(controls.replace(pendingLookup, pendingLookup.confirmWrite("job", nextWrite))).isTrue();
                    });
                    assertThat(reader.selected(1, Map.of(42, Map.of("_id", 42)))).containsEntry(42, latest);
                    assertThat(afterBlockedLookup.get()).isNull();

                    var beforeMatch = controls.load(id).orElseThrow();
                    var matchWrite = new SrsReplicaControl.Write("apply-through-102", 102);
                    var pendingMatch = beforeMatch.beginWrite("job", matchWrite);
                    assertThat(controls.replace(beforeMatch, pendingMatch)).isTrue();
                    afterBlockedLookup.set(() -> assertThat(controls.replace(
                            pendingMatch, pendingMatch.confirmWrite("job", matchWrite))).isTrue());
                    assertThat(reader.read(List.of(root)).orElseThrow()).singleElement()
                            .satisfies(item -> assertThat(item.row().after()).isEqualTo(latest));
                    assertThat(afterBlockedLookup.get()).isNull();

                    var unchanged = consumers.progress(run.context()).orElseThrow();
                    var otherKey = new ScopedNestReplicaLookups.Input(run, "source", f.chain(), "sales", "", table,
                            input.floor(), input.keyVersion() + 1, input.rowKey(), input.preservedIdField());
                    for (var wrong : List.of(
                            new ScopedNestReplicaLookups.SnapshotInput(input, 1, table, ready.generation() + 1, 1, 16, 8192),
                            new ScopedNestReplicaLookups.SnapshotInput(otherKey, 1, table, ready.generation(), 1, 16, 8192))) {
                        var stale = new ScopedNestReplicaLookups(Map.of(), Map.of(owner, List.of(wrong)), null,
                                Map.of(owner, tree.snapshotBranches()), Map.of(owner, 1));
                        assertThatThrownBy(() -> stale.bindSnapshot(hz, tree.assembler()).read(List.of(root)))
                                .isInstanceOfSatisfying(TapstateException.class,
                                        failure -> assertThat(failure.code()).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE));
                        assertThat(consumers.progress(run.context())).contains(unchanged);
                    }
                    // The current table has _id=42, qty=3. Each lookup must reapply its own path.
                    var reference = new io.tapstate.runtime.engine.nest.NestLookup(List.of("product"), "item",
                            "item", "selections", List.of("line_id"), "orders", List.of("selected"),
                            List.of("id"), List.of(), 1);
                    var from = io.tapstate.core.model.FromClause.list(io.tapstate.core.model.FromRef.literal(table));
                    var rename = io.tapstate.core.model.Step.inline("rename", from, new TransformBody.MapProjection(
                            Map.of("line_id", new io.tapstate.core.model.FieldRule.Rename("_id"),
                                    "quantity", new io.tapstate.core.model.FieldRule.Rename("qty"))), null);
                    for (boolean visible : List.of(true, false)) {
                        var filter = io.tapstate.core.model.Step.inline("visible", from,
                                new TransformBody.Filter("after.qty " + (visible ? "==" : "!=") + " 3"), null);
                        var stages = List.of(filter, rename).stream().map(step ->
                                new io.tapstate.runtime.engine.nest.NestBinding.OutputStage(step.id(),
                                        StoreBackedDagSource.transformPort(step, List.of()))).toList();
                        var path = new ScopedNestReplicaLookups.Projection(input, table, List.of("line_id"), stages, false);
                        var projected = new ScopedNestReplicaLookups(Map.of("selections", input), Map.of(), null, Map.of(),
                                Map.of(), Map.of(), Map.of("selections", path)).bind(hz, reference);
                        var selected = projected.selection(Map.of("line_id", 42, "quantity", 2));
                        assertThat(selected).containsOnlyKeys("line_id");
                        var result = projected.read(Map.of(List.of(42), selected)).get(List.of(42));
                        if (visible) assertThat(result).containsEntry("line_id", 42).containsEntry("quantity", 3)
                                .doesNotContainKeys("_id", "qty");
                        else assertThat(result).isEmpty();
                    }

                    var failedJob = new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", f.chain()), null);
                    var keys = new java.util.LinkedHashMap<Object, Map<String, Object>>();
                    for (int n = 1; n <= 64; n++) keys.put(n, Map.of("_id", n));
                    var projection = new ScopedNestReplicaLookups.Projection(input, table, List.of("_id"), List.of(), false);
                    var bound = new ScopedNestReplicaLookups(Map.of(), Map.of(owner, List.of(selection)), null, Map.of(),
                            Map.of(), Map.of(owner, Map.of(table, projection)), Map.of());
                    var source = bound.bindRows(hz, tree.assembler()).get(table);
                    source.check();
                    healthChecks.set(0);
                    assertThat(source.tryReadGroup(keys).orElseThrow()).containsOnlyKeys(42).containsEntry(42, latest);
                    assertThat(healthChecks.get()).isOne();
                    terminalFailure.set(failedJob);
                    assertThatThrownBy(() -> source.tryReadGroup(keys)).isSameAs(failedJob);
                    assertThatThrownBy(source::check).isSameAs(failedJob);
                    assertThat(consumers.progress(run.context())).contains(unchanged);
                    terminalFailure.set(null);
                    pages.set(0);
                    healthChecks.set(0);
                    assertThat(reader.selected(1, keys)).containsEntry(42, latest);
                    assertThat(pages.get()).isEqualTo(4);
                    assertThat(healthChecks.get()).isEqualTo(2);
                    pages.set(0);
                    failAfterPage.set(() -> terminalFailure.set(failedJob));
                    assertThatThrownBy(() -> reader.selected(1, keys)).isSameAs(failedJob);
                    assertThat(pages.get()).isEqualTo(4);
                    assertThat(consumers.progress(run.context())).contains(unchanged);
                    assertThatThrownBy(() -> reader.read(List.of(root))).isSameAs(failedJob);
                    assertThatThrownBy(() -> reader.selected(1, Map.of(42, Map.of("_id", 42)))).isSameAs(failedJob);
                    assertThat(consumers.progress(run.context())).contains(unchanged);
                    terminalFailure.set(null);
                    // Even when every lookup succeeds, detect a dead job before page 17.
                    for (int n = 65; n <= 257; n++) keys.put(n, Map.of("_id", n));
                    pages.set(0);
                    failAfterPage.set(() -> terminalFailure.set(failedJob));
                    assertThatThrownBy(() -> reader.selected(1, keys)).isSameAs(failedJob);
                    assertThat(pages.get()).isEqualTo(16);
                    terminalFailure.set(null);

                    // A blocked page must consult job health before retrying within the group.
                    var beforeFailure = controls.load(id).orElseThrow();
                    var orphaned = beforeFailure.beginWrite("job", new SrsReplicaControl.Write("orphaned", 103));
                    var blocked = new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", f.chain()), null);
                    pages.set(0);
                    failAfterPage.set(() -> assertThat(controls.replace(beforeFailure, orphaned)).isTrue());
                    afterBlockedLookup.set(() -> terminalFailure.set(blocked));
                    assertThatThrownBy(() -> reader.selected(1, keys)).isSameAs(blocked);
                    assertThat(pages.get()).isEqualTo(5);
                    assertThat(consumers.progress(run.context())).contains(unchanged);
                    assertThatThrownBy(() -> reader.read(List.of(root))).isSameAs(blocked);
                    assertThat(controls.load(id)).contains(orphaned);
                } finally {
                    read.cancel(true);
                }
            } finally {
                hz.shutdown();
            }
            assertThat(consumers.beginWriterRun(run.context(), run.membershipRevision(), "writer",
                    Map.of("t1", List.of("target"), table, List.of("target")), run.originalClaim())).isTrue();
            for (String name : List.of("t1", table)) assertThat(consumers.advanceWriter(run.context(), run.membershipRevision(),
                    "writer", name, "target", new WriterProgress(SourceOrder.snapshotRow(1), null), run.originalClaim())).isTrue();
            assertThat(consumers.progress(run.context()).orElseThrow().cursor().snapshotCompletedTables())
                    .containsExactlyInAnyOrder("t1", table);
            assertThat(nextSequenceAfterRestart(f, table)).isEqualTo(101);
        });
    }

    @Test void fanOutResumesAtTheOriginalEventUntilEveryTargetWriterLands() throws Exception {
        withFixture(99L, false, f -> {
            var run = f.run;
            var table = "t2";
            var ring = SrsRingbuffer.ringName(f.chain(), table);
            var log = f.stores.log();
            var models = new LinkedHashMap<String, SrsModelKey>();
            for (var name : List.of("t1", table)) {
                var key = new SrsModelKey(f.chain(), name, run.cacheScope().cacheIncarnation(), 1, 0);
                var shape = new SourceTable(name, List.of(new SourceField("id", "integer")), List.of("id"), List.of());
                f.stores.models().publish(new SrsModel(key, SrsRingbuffer.ringName(f.chain(), name), shape, 0), f.capture);
                models.put(name, key);
            }
            var store = f.stores.consumers();
            var initial = store.progress(run.context()).orElseThrow();
            assertThat(store.pinSnapshot(run.context(), run.membershipRevision(), initial.revision(),
                    new SrsSnapshotPin(1, "seam", models), run.originalClaim())).isTrue();
            var old = Map.<String, Object>of("id", 5, "amount", 20);
            var changed = Map.<String, Object>of("id", 5, "amount", 30);
            log.storeAll(ring, 100, List.of(new SrsLogRecord("opaque-z", Op.INSERT, 100, null, old, 0, f.capture, 1),
                    new SrsLogRecord("opaque-a", Op.UPDATE, 101, old, changed, 0, f.capture, 1)));
            var previous = new ChainPosition(new SourceOrder(1, 100), "opaque-z");
            var tail = new ChainPosition(new SourceOrder(1, 101), "opaque-a");
            var roster = List.of("one.A", "one.B", "one.C", "one.D", "two.A");
            var factory = new ScopedSrsSinkAckFactory(Map.of(table, new ScopedSrsSinkAckFactory.Source(run, table),
                    "t1", new ScopedSrsSinkAckFactory.Source(run, "t1")), "fanout");
            var hz = member(log);
            try (var authorization = ExecutionAuthorization.scoped(run.cacheScope(), f.domain.workloadClaims(run.cacheScope()),
                    Duration.ofSeconds(2), System::nanoTime, () -> true)) {
                hz.getUserContext().put(ExecutionAuthorization.USER_CONTEXT_KEY, authorization);
                hz.getUserContext().put(SrsStoreViews.USER_CONTEXT_KEY, f.domain);
                var claim = run.originalClaim();
                factory.beginRun(hz, Map.of(table, roster, "t1", List.of("two.A")), claim);
                var ack = factory.resolve(hz);
                for (var writer : roster) ack.forWriter(writer).advance(table, previous, claim);
                assertCut(store, run, table, previous);
                ack.forWriter("one.C").advance(table, tail, claim);
                for (var writer : List.of("one.A", "one.D", "two.A"))
                    ack.forWriter(writer).bounded(table, tail.order(), claim);
                var reports = store.progress(run.context()).orElseThrow().writerRun().progress().get(table);
                assertThat(reports).containsOnlyKeys(roster);
                assertThat(reports.get("one.C").lastTokened()).isEqualTo(tail);
                for (var writer : roster) assertThat(reports.get(writer).durableThrough())
                        .isEqualTo(writer.equals("one.B") ? previous.order() : tail.order());
                assertCut(store, run, table, previous);
            } finally {
                hz.shutdown();
            }
            var claims = f.domain.workloadClaims(run.cacheScope());
            var current = claims.read(run.originalClaim().key()).orElseThrow().claim();
            var claim = WorkloadClaimFence.from(claims.advanceExecution(current, 1, Set.of(run.ownerNodeId())).orElseThrow());
            var replacement = SrsConsumerRun.of(run.scope(), store.attach(run.context(), run.membershipRevision(),
                    Set.of("t1", table), claim).orElseThrow());
            assertThat(claim.executionGeneration()).isGreaterThan(run.executionGeneration());
            try (var reopened = MongoCacheDomain.connect(f.endpoint, Duration.ofSeconds(5), "replay-it")) {
                var durable = reopened.srs(run.cacheScope(), () -> {});
                var restarted = member(durable.log());
                try (var authorization = ExecutionAuthorization.scoped(run.cacheScope(), reopened.workloadClaims(run.cacheScope()),
                        Duration.ofSeconds(2), System::nanoTime, () -> true)) {
                    restarted.getUserContext().put(ExecutionAuthorization.USER_CONTEXT_KEY, authorization);
                    restarted.getUserContext().put(SrsStoreViews.USER_CONTEXT_KEY, reopened);
                    assertCut(durable.consumers(), run, table, previous);
                    var recovery = new ScopedSrsReadCursorPublisherFactory(replacement, table).recoveryProgress(restarted);
                    var reader = SrsRingReader.resumingAfter(new SrsRingbuffer(restarted.getRingbuffer(ring)),
                            recovery.sequence().orElseThrow(), recovery.confirmed().orElseThrow(), ignored -> {}, ring, durable.log());
                    assertThat(reader.fill((item, seq) -> {
                        assertThat(seq).isEqualTo(101);
                        assertThat(item.srcPos().token()).isEqualTo(tail.token());
                        assertThat(item.before()).isEqualTo(old);
                        assertThat(item.after()).isEqualTo(changed);
                    }, 2)).isOne();
                    var resumed = new ScopedSrsSinkAckFactory(Map.of(table, new ScopedSrsSinkAckFactory.Source(replacement, table),
                            "t1", new ScopedSrsSinkAckFactory.Source(replacement, "t1")), "replayed");
                    resumed.beginRun(restarted, Map.of(table, roster, "t1", List.of("two.A")), claim);
                    assertThatThrownBy(() -> factory.resolve(restarted).forWriter("one.B")
                            .bounded(table, tail.order(), run.originalClaim())).isInstanceOf(TapstateException.class);
                    assertCut(durable.consumers(), replacement, table, previous);
                    var ack = resumed.resolve(restarted);
                    ack.forWriter("one.C").advance(table, tail, claim);
                    for (var writer : List.of("one.A", "one.B", "one.D")) {
                        ack.forWriter(writer).bounded(table, tail.order(), claim);
                        assertCut(durable.consumers(), run, table, previous);
                    }
                    ack.forWriter("two.A").advance(table, tail, claim);
                    assertCut(durable.consumers(), run, table, tail);
                } finally {
                    restarted.shutdown();
                }
            }
            assertThat(nextSequenceAfterRestart(f, table, replacement)).isEqualTo(102);
        });
    }

    private static void assertCut(SrsConsumerStore store, SrsConsumerRun run, String table, ChainPosition expected) {
        var progress = store.progress(run.context()).orElseThrow();
        assertThat(progress.cursor().sinkAckedByTable()).containsEntry(table, expected);
        assertThat(progress.ringDoneThrough()).containsEntry(table, expected.order().seq());
    }

    @Test void aNestWatermarkDoesNotPreventRecoveryOfAnEmptyTableLog() throws Exception {
        withFixture(f -> {
            String chain = f.chain();
            String quietTable = "t2";
            String ringName = SrsRingbuffer.ringName(chain, quietTable);
            var consumers = f.stores.consumers();
            var run = f.run;
            var models = new LinkedHashMap<String, SrsModelKey>();
            for (String table : List.of("t1", quietTable)) {
                var key = new SrsModelKey(chain, table, run.cacheScope().cacheIncarnation(), 1, 0);
                var shape = new SourceTable(table, List.of(new SourceField("id", "integer")), List.of("id"), List.of());
                f.stores.models().publish(new SrsModel(key, SrsRingbuffer.ringName(chain, table), shape, 0), f.capture);
                models.put(table, key);
            }
            var initial = consumers.progress(run.context()).orElseThrow();
            assertThat(consumers.pinSnapshot(run.context(), run.membershipRevision(), initial.revision(),
                    new SrsSnapshotPin(1, "snapshot-seam", models), run.originalClaim())).isTrue();
            var roster = Map.of("t1", List.of("sink"), quietTable, List.of("sink"));
            assertThat(consumers.beginWriterRun(run.context(), run.membershipRevision(), "before-restart", roster,
                    run.originalClaim())).isTrue();
            for (String table : roster.keySet()) {
                assertThat(consumers.advanceWriter(run.context(), run.membershipRevision(), "before-restart", table,
                        "sink", new WriterProgress(SourceOrder.snapshotRow(1), null), run.originalClaim())).isTrue();
            }
            var loaded = consumers.progress(run.context()).orElseThrow();
            assertThat(loaded.cursor().snapshotCompletedTables()).containsExactlyInAnyOrder("t1", quietTable);
            assertThat(loaded.ringDoneThrough()).containsEntry(quietTable, -1L);

            assertThat(f.stores.chains().openEpoch(chain, 1, f.capture)).hasValue(2);
            // NEST can hold a snapshot row while forwarding a bound at the end of the preceding epoch.
            var held = SourceOrder.snapshotRow(2);
            var axes = ChainAxes.assign(List.of(ringName));
            var level = new LevelBounds(Map.of(0, List.of(ringName)), axes, ignored -> held);
            var promise = level.observe(0, axes.axisOf(ringName), FrontierOrders.pack(ringName, held)).orElseThrow();
            var boundary = FrontierOrders.unpack(promise);
            assertThat(boundary).isEqualTo(new SourceOrder(1, 140737488355326L));
            assertThat(consumers.advanceWriter(run.context(), run.membershipRevision(), "before-restart", quietTable,
                    "sink", new WriterProgress(boundary, null), run.originalClaim())).isTrue();
            assertThat(f.stores.log().bounds(ringName)).isEqualTo(new SrsLogBounds(-1, -1));

            assertThat(nextSequenceAfterRestart(f, quietTable)).isZero();
        });
    }

    @Test void recoveryStartsPastCeilingAfterTheCeilingReportArrivesFirst() throws Exception {
        assertRecoveryStartsPastCeiling(true);
    }

    @Test void recoveryStartsPastCeilingAfterTheEpochEndReportArrivesFirst() throws Exception {
        assertRecoveryStartsPastCeiling(false);
    }

    private void assertRecoveryStartsPastCeiling(boolean ceilingFirst) throws Exception {
        withFixture(f -> {
            var run = f.run;
            String table = "t1";
            String ringName = SrsRingbuffer.ringName(run.miningChainId(), table);
            var model = new SrsModelKey(run.miningChainId(), table, run.cacheScope().cacheIncarnation(), 1, 0);
            var shape = new SourceTable(table, List.of(new SourceField("id", "integer")), List.of("id"), List.of());
            f.stores.models().publish(new SrsModel(model, ringName, shape, 0), f.capture);

            long ceiling = SourceOrder.MAX_FRONTIER_SEQUENCE;
            var log = f.stores.log();
            log.storeAll(ringName, 12, List.of(new SrsLogRecord(null, Op.INSERT, 1, null,
                    Map.of("id", 12), 0, f.capture, 1), new SrsLogRecord(null, Op.INSERT, 1, null,
                    Map.of("id", 13), 0, f.capture, 1)));
            log.storeAll(ringName, ceiling, List.of(new SrsLogRecord(null, Op.INSERT, 1, null,
                    Map.of("id", 14), 0, f.capture, 1)));

            var consumers = f.stores.consumers();
            String writerRun = "before-restart";
            var writers = Map.of(table, List.of("ceiling", "epoch-end"), "t2", List.of("sink"));
            assertThat(consumers.beginWriterRun(run.context(), run.membershipRevision(), writerRun, writers,
                    run.originalClaim())).isTrue();
            var settled = new WriterProgress(new SourceOrder(1, 12), null);
            for (String writer : writers.get(table)) {
                assertThat(consumers.advanceWriter(run.context(), run.membershipRevision(), writerRun, table,
                        writer, settled, run.originalClaim())).isTrue();
            }

            var atCeiling = new WriterProgressUpdate(table, "ceiling", new WriterProgress(new SourceOrder(1, ceiling), null));
            var atEpochEnd = new WriterProgressUpdate(table, "epoch-end", new WriterProgress(new SourceOrder(1, Long.MAX_VALUE), null));
            var reports = ceilingFirst ? List.of(atCeiling, atEpochEnd) : List.of(atEpochEnd, atCeiling);
            for (var report : reports) {
                assertThat(consumers.advanceWriter(run.context(), run.membershipRevision(), writerRun, report.table(),
                        report.writerId(), report.progress(), run.originalClaim())).isTrue();
                if (report == reports.getFirst()) {
                    assertThat(consumers.progress(run.context()).orElseThrow().ringDoneThrough()).containsEntry(table, 12L);
                }
            }
            assertThat(nextSequenceAfterRestart(f, table)).isEqualTo(ceiling + 1);
        });
    }

    private static long nextSequenceAfterRestart(Fixture f, String table) {
        return nextSequenceAfterRestart(f, table, f.run);
    }

    private static long nextSequenceAfterRestart(Fixture f, String table, SrsConsumerRun run) {
        var log = f.stores.log();
        String ringName = SrsRingbuffer.ringName(run.miningChainId(), table);
        var restarted = member(log);
        var claims = f.domain.workloadClaims(run.cacheScope());
        try (var authorization = ExecutionAuthorization.scoped(run.cacheScope(), claims, Duration.ofSeconds(2),
                System::nanoTime, () -> true)) {
            restarted.getUserContext().put(ExecutionAuthorization.USER_CONTEXT_KEY, authorization);
            restarted.getUserContext().put(SrsStoreViews.USER_CONTEXT_KEY, f.domain);
            var recovery = new ScopedSrsReadCursorPublisherFactory(run, table).recoveryProgress(restarted);
            var ring = new SrsRingbuffer(restarted.getRingbuffer(ringName));
            return SrsRingReader.resumingAfter(ring, recovery.sequence().orElseThrow(),
                    recovery.confirmed().orElse(null), ignored -> {}, ringName, log).nextReadSequence();
        } finally {
            restarted.shutdown();
        }
    }

    @Test void nativeProducerRejectsChangedDiscoveryBeforeReopeningTheSourceStream() throws Exception {
        withFixture(f -> {
            var member = member(f.stores.log());
            try {
                var first = writer(f,member,1); var health = new io.tapstate.runtime.srs.CaptureHealth();
                try (var source = first.start(f.port().withStreamPreparation(first::prepare),f.config(),io.tapstate.spi.capture.CaptureStart.present(),health)) { streamEnded(f,health); }
                var before = f.stores.chains().load(f.chain()).orElseThrow().checkpoint();
                f.stores.chains().openEpoch(f.chain(),1,f.capture).orElseThrow(); f.flag("changedModel").set(true);
                var second = writer(f,member,2);
                assertThatThrownBy(() -> second.start(f.port().withStreamPreparation(second::prepare),f.config(),
                        io.tapstate.spi.capture.CaptureStart.resume(new io.tapstate.spi.capture.SourcePosition(before.position().token())),new io.tapstate.runtime.srs.CaptureHealth()))
                        .isInstanceOfSatisfying(TapstateException.class,error -> assertThat(error.code()).isEqualTo(IoError.SRS_MODEL_UNAVAILABLE));
                assertThat(f.count("streams")).isOne();
                assertThat(f.stores.chains().load(f.chain()).orElseThrow().checkpoint()).isEqualTo(before);
                var retained = f.stores.models().publishedForNewSnapshot(f.chain(),Map.of("t1",io.tapstate.runtime.srs.SrsRingbuffer.ringName(f.chain(),"t1"),
                        "t2",io.tapstate.runtime.srs.SrsRingbuffer.ringName(f.chain(),"t2"))).orElseThrow();
                assertThat(retained).hasSize(2).allSatisfy((table,model) -> assertThat(model.key().captureEpoch()).isEqualTo(1));
            } finally { member.shutdown(); }
        });
    }
    private static io.tapstate.runtime.srs.SrsCaptureWriter writer(Fixture f,com.hazelcast.core.HazelcastInstance member,long epoch) {
        f.stores.chains().requestTables(f.chain(),Set.of("t1","t2"),f.capture);
        assertThat(f.stores.chains().publishServingTables(f.chain(),epoch,Set.of("t1","t2"),f.capture)).isTrue();
        var scope = new CacheBusinessScope(f.run.scope().clusterId(),f.run.scope().bindingVersion(),f.run.scope().cacheIncarnation());
        return new io.tapstate.runtime.srs.SrsCaptureWriter(scope,f.stores.chains().load(f.chain()).orElseThrow(),f.capture,f.stores,member,() -> {});
    }
    private static void streamEnded(Fixture f,io.tapstate.runtime.srs.CaptureHealth health) throws InterruptedException {
        boolean ended = ((java.util.concurrent.CountDownLatch) f.state.get("streamEnded")).await(10,java.util.concurrent.TimeUnit.SECONDS);
        assertThat(health.failure()).isEmpty(); assertThat(ended).as("the owned source callback completed").isTrue();
    }
    private static com.hazelcast.core.HazelcastInstance member(SrsLogStore log) {
        var config = new com.hazelcast.config.Config().setClusterName("native-pdk-producer-"+UUID.randomUUID());
        config.setProperty("hazelcast.phone.home.enabled","false"); config.setProperty("hazelcast.shutdownhook.enabled","false");
        config.setProperty("hazelcast.operation.thread.count","2"); config.setProperty("hazelcast.operation.generic.thread.count","2");
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false); config.getJetConfig().setEnabled(false);
        config.addRingBufferConfig(new com.hazelcast.config.RingbufferConfig("srs.*").setCapacity(8).setBackupCount(0)
                .setInMemoryFormat(com.hazelcast.config.InMemoryFormat.OBJECT).setRingbufferStoreConfig(new com.hazelcast.config.RingbufferStoreConfig()
                        .setEnabled(true).setFactoryImplementation(new io.tapstate.runtime.srs.SrsLogRingbufferStoreFactory(log))));
        config.getSerializationConfig().addSerializerConfig(new com.hazelcast.config.SerializerConfig()
                .setTypeClass(io.tapstate.runtime.srs.SrsItem.class).setImplementation(new io.tapstate.runtime.srs.SrsItemSerializer()));
        return com.hazelcast.core.Hazelcast.newHazelcastInstance(config);
    }
    private static void withFixture(Scenario scenario) throws Exception {
        withFixture(-1L, false, scenario);
    }
    private static void withFixture(long childThrough, boolean transferOwner, Scenario scenario) throws Exception {
        withFixture(childThrough, transferOwner, "retention", scenario);
    }
    private static void withFixture(long childThrough, boolean transferOwner, String retention, Scenario scenario) throws Exception {
        var state = new ConcurrentHashMap<String,Object>();
        for (String key : List.of("reads","earlyReads","inits","discoveries","stops","streams")) state.put(key,new AtomicInteger());
        state.put("streamEnded",new java.util.concurrent.CountDownLatch(1)); state.put("streamOffset",new AtomicReference<>());
        state.put("changedModel",new AtomicBoolean()); state.put("pinned",new AtomicBoolean()); System.getProperties().put(PreparedPinnedSnapshotSource.STATE,state);
        String suffix = UUID.randomUUID().toString().replace("-",""); String config = "prepared_config_"+suffix, cache = "prepared_cache_"+suffix;
        var endpoint = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,MONGO.getReplicaSetUrl(),cache,null);
        var settings = new MongoConnectionSettings(MONGO.getReplicaSetUrl(config),null,Duration.ofSeconds(5));
        try (var observer = MongoClients.create(MONGO.getReplicaSetUrl())) {
            try (var configuration = MongoConfigurationBootstrap.prepare(settings,"cluster","installation","setup",1);
                 var domain = MongoCacheDomain.connect(endpoint,Duration.ofSeconds(5),"pdk-prepared-it")) {
                var target = new SourceResource(StorageBinding.defaultSourceId(StorageBinding.Mode.OP),null,"mongodb",Map.of("uri","mongodb://master.invalid/master"),null,null,null,null);
                var setup = new StorageSetupScope("cluster","installation","setup",1);
                var binding = configuration.bindings().commitWithFirstCache(setup,StorageBinding.Mode.OP,endpoint,target);
                domain.prepareFirstAuth(binding.firstCreation().orElseThrow()); var scope = domain.prepareInitialBusiness(binding.preparation(),() -> {});
                if (transferOwner) {
                    // Releasing an executed claim records its final authorization in the prepared capacity ledger.
                    configuration.bindings().complete(binding.binding().setup());
                    configuration.firstAdmin().create(configuration.firstAdmin().load().orElseThrow().scope(),
                            new User("admin", "fixture-hash", "admin"));
                    configuration.prepareClusterRecoveryStorage(binding.preparation(), domain, () -> {});
                }
                var claims = domain.workloadClaims(scope); var owner = new WorkloadOwner("node","boot");
                var node = WorkloadClaimFence.from(claims.acquire(new WorkloadClaimKey("cluster",WorkloadClaimType.NODE_SESSION,"node"),owner,1,Duration.ofMinutes(2)).claim());
                var source = new SourceResource("source",null,"fixture",Map.of(),io.tapstate.core.model.SourceMode.CDC,
                        List.of(TableRef.literal("t1"), TableRef.literal("t2")), new Srs("chain", retention, null, null, true), null);
                configuration.artifacts().create(source);
                var pipeline = new PipelineResource("pipeline",null,List.of(io.tapstate.core.model.SourceRef.spec("source",true)),null,null,null,null,null);
                configuration.artifacts().create(pipeline);
                var physical = new PipelineIntentScope("cluster",scope.bindingVersion(),scope.cacheIncarnation(),"pipeline",1);
                configuration.intents().compareAndSet(physical,0,new DesiredState("pipeline",PipelineState.RUNNING,CanonicalHash.of(pipeline),false));
                var inputs=PipelinePreparationInputs.of(physical,pipeline,Map.of("source",source),Map.of("source",Set.of("t1","t2")));
                var grant = ((FirstPipelineCreationResult.Issued)configuration.preparations().issueFirstCreate(physical,node,inputs)).creation();
                var preparations = domain.pipelinePreparations(scope,() -> {});
                var receipt = preparations.seed(preparations.reserveFirst(grant,Duration.ofMinutes(2)),configuration.preparations(),Instant.parse("2026-10-19T00:00:00Z"));
                configuration.preparations().complete(receipt);
                var held = claims.acquirePipeline(physical,owner,1,Duration.ofMinutes(2)).claim();
                var pipelineFence = WorkloadClaimFence.from(claims.advanceExecution(held,1,Set.of(owner.nodeId())).orElseThrow());
                var captureGrant=((CaptureCreationResult.Issued)configuration.capturePreparations().issueFirstCreate(
                        new CapturePreparationRequest(physical,pipelineFence,node,"source",inputs))).creation();
                var firstCapture=domain.capturePreparations(scope,() -> {}).createFirst(captureGrant);
                var capture=WorkloadClaimFence.from(claims.acquire(firstCapture.claim().key(),owner,1,Duration.ofMinutes(2)).claim());
                String chain = firstCapture.preparation().chainId();
                var stores = domain.srs(scope,() -> {});
                stores.chains().prepare(chain,"retention",capture);
                stores.chains().openEpoch(chain,0,capture).orElseThrow();
                var context = new SrsConsumerContext(new SrsConsumerKey(chain,"pipeline","source"),1);
                var member = stores.consumers().attach(context,0,Set.of("t1","t2"),pipelineFence).orElseThrow();
                stores.consumers().startReadingAfter(context,member.revision(),0,"t1",-1,pipelineFence);
                stores.consumers().startReadingAfter(context,member.revision(),1,"t2",childThrough,pipelineFence);
                scenario.run(new Fixture(domain,stores,SrsConsumerRun.of(physical,member),capture,state,observer.getDatabase(cache), configuration, node, source, endpoint));
                assertThat(observer.getDatabase(config).listCollectionNames()).doesNotContain("srs_models","srs_consumer_offsets");
            } finally { observer.getDatabase(cache).drop(); observer.getDatabase(config).drop(); }
        } finally { System.getProperties().remove(PreparedPinnedSnapshotSource.STATE); }
    }
    private record Fixture(MongoCacheDomain domain,SrsStores stores,SrsConsumerRun run,WorkloadClaimFence capture,Map<String,Object> state,com.mongodb.client.MongoDatabase database,
            MongoConfigurationDomain configuration, WorkloadClaimFence node, SourceResource source, StorageBinding.Connection endpoint) {
        SrsConsumerRun peer() { return peer(source); }

        SrsConsumerRun peer(SourceResource definition) {
            var cache = run.cacheScope();
            var peer = new PipelineResource("peer", null, List.of(io.tapstate.core.model.SourceRef.spec(definition.id(), true)),
                    null, null, null, null, null);
            configuration.artifacts().create(peer);
            var scope = new PipelineIntentScope("cluster", cache.bindingVersion(), cache.cacheIncarnation(), "peer", 1);
            configuration.intents().compareAndSet(scope, 0, new DesiredState("peer", PipelineState.RUNNING, CanonicalHash.of(peer), false));
            var inputs = PipelinePreparationInputs.of(scope, peer, Map.of(definition.id(), definition), Map.of(definition.id(), Set.of("t2")));
            var grant = ((FirstPipelineCreationResult.Issued) configuration.preparations().issueFirstCreate(scope, node, inputs)).creation();
            var preparations = domain.pipelinePreparations(cache, () -> {});
            var receipt = preparations.seed(preparations.reserveFirst(grant, Duration.ofMinutes(2)),
                    configuration.preparations(), Instant.parse("2026-10-19T00:00:00Z"));
            configuration.preparations().complete(receipt);
            var claims = domain.workloadClaims(cache);
            var held = claims.acquirePipeline(scope, node.owner(), 1, Duration.ofMinutes(2)).claim();
            var fence = WorkloadClaimFence.from(claims.advanceExecution(held, 1, Set.of(node.owner().nodeId())).orElseThrow());
            var context = new SrsConsumerContext(new SrsConsumerKey(chain(), "peer", definition.id()), 1);
            return SrsConsumerRun.of(scope, stores.consumers().attach(context, 0, Set.of("t2"), fence).orElseThrow());
        }

        String chain() { return run.miningChainId(); }
        SrsSnapshotPreparation owner() { return new SrsSnapshotPreparation(domain,run,Map.of("t1","ring-t1","t2","ring-t2"),7,() -> {}); }
        CaptureConfig config() { return new CaptureConfig("prepared-native",Map.of(),List.of("t1","t2")).at(new PipelineNode("pipeline","source")); }
        int count(String key) { return ((AtomicInteger)state.get(key)).get(); }
        AtomicBoolean flag(String key) { return (AtomicBoolean)state.get(key); }
        PdkCapturePort port() throws Exception {
            Path classes = Path.of(PreparedPinnedSnapshotSource.class.getProtectionDomain().getCodeSource().getLocation().toURI());
            return new PdkCapturePort(id -> new ConnectorRef(List.of(classes),PreparedPinnedSnapshotSource.class.getName(),"2.0.8",null));
        }
        void publish(Map<String,SourceTable> actual,boolean wrong) {
            actual.forEach((table,model) -> {
                var shape = wrong && table.equals("t1") ? new SourceTable(table,List.of(new SourceField("wrong","string")),List.of(),List.of()) : model;
                stores.models().publish(new SrsModel(new SrsModelKey(chain(),table,run.scope().cacheIncarnation(),1,0),"ring-"+table,shape,0),capture);
            });
        }
    }
    @FunctionalInterface private interface Scenario { void run(Fixture fixture) throws Exception; }
}
